//! One shared slot: boot a child, serve runs on its seats, read the stop
//! reports of each run, kill the child when its rules say so, and give
//! each run its end.
//!
//! Rules of one child:
//! - A frame outside the rules of `seat_runs` is a protocol violation: the
//!   child is killed, and every run of it ends as at a loss.
//! - A `loop_blocked` report kills the child at once.
//! - A closing child is killed once no run in it has time left; each run
//!   then ends past its deadline.
//! - A result frame that says the child ends itself (its core stopped)
//!   closes the child to new runs. Once it holds no run, the slot waits for
//!   its exit, with no stop frame; a run that it still holds ends at its
//!   exit, as at a loss.
//! - A run with no end at its backstop, whose child reported neither the
//!   due step of its stop nor its end, kills the child. A backstop that
//!   would kill first holds for the frame that the child is writing and for
//!   one gap behind it ([`super::reception_hold`]).
//! - A run whose child reported its end path (`end_progress`) is at its
//!   first backstop as long as the end path reports new work: each report
//!   moves the first backstop to the end-path window from now at the least. An
//!   end path with no new work for that window past its first backstop kills
//!   the child, and the run ends `TASK_TIMEOUT`, retried isolated.
//! - The time in which this process stood still (its container or its host was
//!   paused) does not count against the child, which stood still with it:
//!   after it, the backstop of each run and the report bound of each wake-up
//!   has its whole window again.
//! - The runner beats of every run of a child end when a kill is sent.
//! - A child is killed once, whatever the cause, and the slot keeps one
//!   record of the kill ([`KillSent`]). From then on the slot still reads
//!   the frames that the child wrote, until its exit is seen or the kill wait
//!   after the kill ends: then the child is lost, by the cause of its kill.
//! - A run that is stuck (it did not stop after its cancel rounds, or a
//!   thread seat ran it past its limit) makes its child drain: the child
//!   takes no new run, and the worker kills it when only stuck runs remain
//!   in it, or at the `max_drain_time` of its pool after it began to drain,
//!   whichever comes first.
//! - A closing child (any close reason but the stop of the pools) that
//!   still holds an occupant with time left moves to its own task beside
//!   the slot ([`drain`]), stuck occupant or not, and the slot boots a
//!   replacement child that serves new runs and wake-ups at once. A closing
//!   child never holds the seats of its slot: its occupants may wait for
//!   wake-ups of their own runs (a stop, a deadline), which need a seat of
//!   the same pool. A slot holds at most two children; its drain clock
//!   starts at its first stuck occupant, as above.
//! - At a loss, a run whose end is its own (a body that returned, a lost
//!   claim) ends with it; every other run is an occupant
//!   of the child's exit, and each gets its share of one report of the
//!   exit, with the trigger of the exit by the kill the worker sent or the
//!   cause of the loss ([`super::child_exit`]). When the exit is not seen
//!   within the kill wait, the occupants keep that verdict and wait for the
//!   exit, or for the seat lease bound of the child
//!   ([`super::unseen_exit`]); the slot boots its next child meanwhile.
//! - A wake-up takes one seat as a run does ([`super::shared_wake_up`]):
//!   its end frame frees the seat; a stuck wake-up makes the child drain;
//!   at a loss it is an occupant of the same one report of the exit as the
//!   runs of the child.
//! - A slot defect (a run frame that cannot be encoded, a panic of the slot
//!   task) kills the child; every run of it is then an occupant of the
//!   report of the exit, as at a loss. Repeated defects fail the pools ([`super::defects`]).
//! - An operator cancel routed to a run ([`CancelBell`]) sends `cancel_run`
//!   for it while its stop is not reported. The child answers
//!   `cancel_fired`, then ends the run as cancelled; the end is
//!   `Cancelled`. A run that the parent sent the cancel to is the
//!   stop-requested occupant of the exit at every kill or loss of its child:
//!   the end of its row cancels it. A cancelled run with time left is no
//!   reason to kill its child. One that does not stop is stuck, as after its
//!   deadline: the child drains, and a neighbour that needs longer than the
//!   `max_drain_time` is killed with it.
//! - A stop for a lost claim routed to a run takes the same path with the
//!   cause `claim_lost`: an async run gets the cancel at its next `await`,
//!   then the cancel rounds after its grace, and the child closes after the
//!   rounds; a thread run cannot be stopped, and its child is killed once no
//!   run in it has time left, at the latest at its deadline. The end is
//!   `ClaimLost`, and nothing is written.

use std::sync::Arc;
use std::time::Duration;

use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::board::{ChildDrain, DrainClockRun, KilledChild, SlotPhase};
use super::booting::{boot_child_releasing_waiting, AfterFailedBoot, BootSlot, Booted};
use super::child_exit::{exit_facts_of, trigger_of_loss, ChildExitReport, SlotOccupant};
use super::defects::{AfterDefect, CatchPanic, GenerationEnd, SharedSlotDefects, SlotDefect};
use super::dispatch::{AttemptEnd, AttemptLog, NotRunCause, ReportedEnd};
use super::first_bound::FirstBound;
use super::hold_record::{HeldRun, HoldRecord};
use super::idle_deaths::{ChildLife, IdleDeaths};
use super::pool::{Answer, SlotHeldChild};
use super::replacement::{reason_of_loss, tell_replaced, ChildLeave, GenerationChild};
use super::seat_runs::{
    check_due_backstop, deadline_state, shared_recycle, Backstop, BodyClock, CancelSend,
    ChildService, CloseCulprit, CloseReason, DueCheck, FirstRearm, FrameOutOfTurn, RunResult,
    RunStopReport, RunStopSent, RunWork, SeatRun, SeatRuns, SharedChildKind, StopReportFrame,
    StopStep,
};
use super::shared::{
    Accepting, QueuedSeatOccupant, QueuedSeatRun, QueuedSeatWakeUp, SeatOccupants,
    SharedPoolShared, SlotRole, Take,
};
use super::shared_stop::{BlockedLoop, DeadlineState, KillReason, KillSent, LoopHolder};
use super::shared_wake_up::{
    finish_with_exit, HeldSeat, SeatWakeUp, SeatWakeUps, WakeUpFrameNotSent, WakeUpOutOfTurn,
    WakeUpReport, WakeUpStep,
};
use crate::worker::cancel_router::{
    AttemptFenceKey, CancelBell, HeldDispatch, RegistryClosed, StopCause, StopTake, WakeUpFenceKey,
};
use crate::worker::executor::protocol::{
    AttemptOccupant, CancelRunCause, CancelTarget, ChildFrame, EndProgressFrame, FailureDetail,
    HostSeatFrame, ParentFrame, ProcessId, RunRef, SharedResultFrame, STOOD_STILL_AFTER,
};
#[cfg(any(test, feature = "test-support"))]
use crate::worker::executor::supervisor::ChildExit;
use crate::worker::executor::supervisor::{
    admit_run, log_core_stopped_child, ChildChannel, ChildLost, EndWithoutTask, FrameWait,
    LossCause, MailboxBound, RunFenceFacts, SendFailure,
};
use crate::worker::probation::{AttemptStuck, BlockedLoopCulprit, ChildExitTrigger};
use perennial_core_durable::host::running_body::wake_up_report::ChildAfterFrame;
use perennial_core_model::core::reported_work::RssReading;
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::events::LostClaimEnd;
use perennial_core_telemetry::telemetry::labels::ReplaceReason;

mod drain;
pub(super) mod in_process;

use drain::{DrainingGeneration, SlotDrain};

/// How often a slot whose child has a bound looks at the clock, at the least:
/// so it sees that this process stood still ([`STOOD_STILL_AFTER`]). Engine
/// tuning: a shorter time only wakes the slot more often.
const CLOCK_LOOK_INTERVAL: Duration = Duration::from_secs(1);

const _: () = assert!(
    CLOCK_LOOK_INTERVAL.as_millis() < STOOD_STILL_AFTER.as_millis(),
    "a slot that wakes in time does not find that its process stood still",
);

/// Whether the runner beats of a run go on.
enum Beats {
    /// The runner beats go on while the dispatch is held; dropping it ends
    /// them. The dispatch also carries the stop routed to the run.
    Held { dispatch: HeldDispatch },
    /// The end was read, a kill was sent, or the child was lost.
    Ended,
}

/// What the slot keeps with each run.
pub(super) struct RunHold {
    answer: Answer,
    beats: Beats,
    backstop: Backstop,
    /// The log record of the hold of `backstop`.
    hold_record: HoldRecord,
    /// The log fields of the attempt.
    log: AttemptLog,
}

impl RunHold {
    /// Gives the run `next`, a backstop that waits for no frame. A hold of the
    /// backstop before it ends here.
    fn end_hold_with(&mut self, next: Backstop) {
        self.backstop = next;
        self.hold_record = HoldRecord::NotHeld;
    }
}

/// Whether the runs of a child were told that the pools stop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StopNotice {
    NotSent,
    /// Each run in flight was told. No run joins after it: the child is
    /// closed.
    Sent,
}

/// Whether a generation told the claim loop that its child is ready
/// (#1148).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReadyNotice {
    /// The child has not been open with a free seat yet: no claim pass
    /// counted it.
    Pending,
    /// Noted on the board once. Later free seats come from ends of runs,
    /// whose outcome writes wake the claim loop.
    Noted,
}

/// One child of the slot and its runs.
pub struct Generation {
    channel: ChildChannel,
    /// Rung when a stop is routed to a run of this child.
    cancel_bell: CancelBell,
    runs: SeatRuns<RunHold>,
    /// What is known about the first backstop of `runs`. Each new time of a
    /// backstop is noted here.
    first_backstop: FirstBound,
    /// The wake-ups on the seats of this child.
    wake_ups: SeatWakeUps,
    service: ChildService,
    /// What the child said it does after its result frames: once one said
    /// `EndsItself`, the child takes no new run.
    child_after: ChildAfterFrame,
    kill: KillSent,
    tasks_done: u64,
    /// The defect that ended this generation, when one did.
    defect: Option<SlotDefect>,
    ready: ReadyNotice,
    stop_notice: StopNotice,
    drain: DrainClock,
}

impl Generation {
    /// A new generation on the ready child of `channel`, open, with no
    /// occupant, on children of `seats` seats.
    fn new(channel: ChildChannel, seats: std::num::NonZeroUsize) -> Self {
        Self {
            channel,
            cancel_bell: CancelBell::default(),
            runs: SeatRuns::new(seats),
            first_backstop: FirstBound::NotKnown,
            wake_ups: SeatWakeUps::new(),
            service: ChildService::Open,
            child_after: ChildAfterFrame::ServesOn,
            kill: KillSent::NotSent,
            tasks_done: 0,
            defect: None,
            ready: ReadyNotice::Pending,
            stop_notice: StopNotice::NotSent,
            drain: DrainClock::NotDraining,
        }
    }

    /// Whether the child takes new occupants: it is open, the worker did not
    /// kill it, it serves on after its result frames, and it did not end or
    /// close its channel. The one rule for placement ([`publish_serving`]),
    /// the ready note ([`note_ready`]) and the slot that takes the occupants
    /// ([`pull_runs`]): placement gives the next run to an open child, so one
    /// that is open there and takes nothing holds the runs of the pool back.
    fn accepting(&self) -> Accepting {
        let ended = self.channel.has_exited() || self.channel.channel_closed();
        match (self.service, &self.kill, self.child_after, ended) {
            (ChildService::Open, KillSent::NotSent, ChildAfterFrame::ServesOn, false) => {
                Accepting::Open
            }
            (ChildService::Open, KillSent::NotSent, ChildAfterFrame::ServesOn, true)
            | (ChildService::Open, KillSent::NotSent, ChildAfterFrame::EndsItself, _)
            | (ChildService::Open, KillSent::Sent { .. }, _, _)
            | (ChildService::Closing(_), _, _, _) => Accepting::NotOpen,
        }
    }

    /// The occupants of the child: its runs and its wake-ups.
    fn occupant_count(&self) -> usize {
        self.runs.count().saturating_add(self.wake_ups.count())
    }

    /// Whether a seat of the child is free: its runs and its wake-ups take
    /// one seat each.
    fn has_free_seat(&self, seats: std::num::NonZeroUsize) -> bool {
        self.occupant_count() < seats.get()
    }

    /// The occupants of the child as placement and the claim see them.
    fn occupants(&self) -> SeatOccupants {
        SeatOccupants {
            attempts: self.runs.count(),
            wake_ups: self.wake_ups.count(),
        }
    }

    /// Whether the child holds an occupant and none has time left: every
    /// run is out of time and every wake-up is stuck.
    fn all_out_of_time(&self, kind: SharedChildKind) -> bool {
        let runs_out = self.runs.count() == 0 || self.runs.all_out_of_time(kind);
        self.occupant_count() > 0 && runs_out && self.wake_ups.all_stuck()
    }

    /// The drain of the child now, as the board keeps it: no drain clock, or
    /// its running drain clock with its stuck occupants.
    pub(super) fn drain_of(&self, kind: SharedChildKind) -> ChildDrain {
        match self.drain {
            DrainClock::NotDraining => ChildDrain::NoDrainClock,
            DrainClock::Draining(clock) => ChildDrain::Running {
                stuck: self.stuck_count(kind),
                clock,
            },
        }
    }

    /// The stuck occupants of the child now: its runs out of time and its
    /// stuck wake-ups. A count above zero starts or continues its drain clock.
    pub(super) fn stuck_count(&self, kind: SharedChildKind) -> u32 {
        let stuck = self
            .runs
            .out_of_time(kind)
            .saturating_add(self.wake_ups.stuck_count());
        u32::try_from(stuck).unwrap_or(u32::MAX)
    }

    /// The child holds `run` from now on.
    fn add_run(&mut self, run: SeatRun<RunHold>) {
        self.note_backstop(run.attached.backstop);
        self.runs.add(run);
    }

    /// Notes the time of `backstop`, which a run of the child has from now on.
    fn note_backstop(&mut self, backstop: Backstop) {
        if let Some(due) = backstop.due_at() {
            self.first_backstop.note(due);
        }
    }
}

/// Whether the child drains: a run of it is stuck, so it takes no new run,
/// and the worker kills it when only stuck runs remain in it, or at
/// `kill_at`, the `max_drain_time` of its pool after it began to drain.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DrainClock {
    NotDraining,
    Draining(DrainClockRun),
}

/// What woke the slot.
enum SlotEvent {
    Frame(FrameWait),
    /// Placement picked this slot.
    Wake,
    /// A stop was routed to a run of the child.
    CancelRequest,
    /// The pools stop or failed.
    PoolStopping,
    DrainDeadline,
    /// The child drained for the `max_drain_time` of its pool.
    DrainTimeLimit,
    /// The worker routed a linger signal to a wake-up of the child.
    WakeUpSignal,
}

/// Whether the generation goes on, moves to the drain of its slot, or
/// ends.
enum Flow {
    Continue,
    /// The child closed with an occupant that has time left: the generation
    /// moves to its own drain task, and the slot boots its replacement.
    HandOff,
    End(GenerationExit),
}

/// How a generation ends.
enum GenerationExit {
    /// The child, closing for this reason, has no run: retire it.
    Retire(CloseReason),
    /// The child said that it ends itself and has no run: wait for its
    /// exit.
    AwaitOwnEnd,
    /// The child is lost: end each run.
    Lost(ChildLost),
}

/// The role of a generation in its slot.
#[derive(Clone, Copy)]
enum GenerationRole {
    /// The slot task serves the generation: it takes new runs while it is
    /// open, and it moves to its own drain task when it closes with an
    /// occupant that has time left, while the slot boots its replacement.
    Serving,
    /// The generation drains in its own task beside the serving one: it
    /// never takes a run.
    Draining,
}

/// How the slot task's serve of one generation ended.
enum SharedServed {
    /// The pools stop or failed during the boot.
    PoolEnded,
    /// The generation ended in the slot task.
    Ended(GenerationEnd),
    /// The child closed with occupants: the generation moves to the drain
    /// of the slot.
    Drains(Box<DrainingGeneration>),
}

/// What a slot task does after a generation ended.
enum SlotNext {
    BootNext,
    Return,
}

/// The slot task: boot a child, serve it, replace it, until the pools stop
/// or fail; then wait for the end of every closed child that drains beside
/// it. `local` is the slot's number in its pool. A defect costs the child
/// and its runs; [`SLOT_DEFECT_LIMIT`] defects with no finished task between
/// them fail the pools.
///
/// [`SLOT_DEFECT_LIMIT`]: super::defects::SLOT_DEFECT_LIMIT
pub(super) async fn run_shared_slot(pool: Arc<SharedPoolShared>, local: usize) {
    let defects = SharedSlotDefects::default();
    let mut drain = SlotDrain::new();
    serve_slot(&pool, local, &defects, &mut drain).await;
    drain.finish().await;
}

/// Boot and serve the generations of slot `local` until the pools stop or
/// fail. A generation that closes with occupants moves to `drain`, and the
/// slot boots its replacement at once.
async fn serve_slot(
    pool: &Arc<SharedPoolShared>,
    local: usize,
    defects: &SharedSlotDefects,
    drain: &mut SlotDrain,
) {
    let index = pool.first + local;
    let mut idle_deaths = IdleDeaths::default();
    loop {
        let mut child = GenerationChild::NotBooted;
        let served = CatchPanic::new(boot_and_serve(
            pool,
            local,
            defects,
            &mut idle_deaths,
            &mut child,
            drain,
        ))
        .await;
        let next = match served {
            Ok(SharedServed::PoolEnded) => SlotNext::Return,
            Ok(SharedServed::Ended(end)) => after_generation(pool, local, defects, child, end),
            Ok(SharedServed::Drains(draining)) => {
                drain.start(pool, local, *draining, defects);
                SlotNext::BootNext
            }
            Err(payload) => {
                // The child of the generation was dropped with it; its
                // channel kills it on drop.
                pool.board.set(index, SlotPhase::Retiring);
                let end = GenerationEnd::Defect(SlotDefect::panicked(payload.as_ref()));
                after_generation(pool, local, defects, child, end)
            }
        };
        match next {
            SlotNext::BootNext => {}
            SlotNext::Return => return,
        }
        match idle_deaths.before_next_boot(&pool.board, index).await {
            AfterFailedBoot::BootAgain => {}
            AfterFailedBoot::PoolFailed => return,
        }
    }
}

/// After the generation of `child` ended in the slot task with `end`:
/// count its defect, tell its replacement, and boot the next child unless
/// the pools stop or failed.
fn after_generation(
    pool: &SharedPoolShared,
    local: usize,
    defects: &SharedSlotDefects,
    child: GenerationChild,
    end: GenerationEnd,
) -> SlotNext {
    let index = pool.first + local;
    pool.publish_load(local, Accepting::NotOpen, SeatOccupants::default());
    let leave = match end {
        GenerationEnd::Ended(leave) => leave,
        GenerationEnd::Defect(defect) => match defects.count(&pool.board, index, defect) {
            AfterDefect::BootAgain => ChildLeave::For(ReplaceReason::SlotDefect),
            AfterDefect::PoolFailed => return SlotNext::Return,
        },
    };
    match pool.board.not_serving() {
        true => SlotNext::Return,
        false => {
            tell_replaced(&pool.board, index, child, leave);
            pool.board.set(index, SlotPhase::Booting);
            SlotNext::BootNext
        }
    }
}

/// Boot a child for the slot and serve it. `child` names the booted child
/// once the boot gave one.
async fn boot_and_serve(
    pool: &Arc<SharedPoolShared>,
    local: usize,
    defects: &SharedSlotDefects,
    idle_deaths: &mut IdleDeaths,
    child: &mut GenerationChild,
    drain: &mut SlotDrain,
) -> SharedServed {
    let boot = BootSlot {
        board: &pool.board,
        index: pool.first + local,
        source: pool.source.as_ref(),
        spawner: &pool.spawner,
        command: &pool.config.command,
        init: &pool.config.init,
        mailbox: MailboxBound::for_seats(pool.seats),
        cpus: &pool.config.child_cpus,
        kill_wait: pool.config.kill_wait,
    };
    match boot_child_releasing_waiting(&boot, || pool.release_waiting()).await {
        Booted::Child(channel) => {
            *child = GenerationChild::Booted(channel.pid());
            serve_generation(pool, local, channel, defects, idle_deaths, drain).await
        }
        Booted::PoolStopped | Booted::PoolFailed => SharedServed::PoolEnded,
    }
}

/// Serve runs on one child until it is lost, killed, or closed and drained,
/// or until it closes with an occupant that has time left while the drain
/// of its slot is free: then it moves to the drain. A panic while the child
/// serves is a defect: the child is killed, and every run of it ends as at
/// a loss.
async fn serve_generation(
    pool: &Arc<SharedPoolShared>,
    local: usize,
    channel: ChildChannel,
    defects: &SharedSlotDefects,
    idle_deaths: &mut IdleDeaths,
    drain: &mut SlotDrain,
) -> SharedServed {
    let mut generation = Generation::new(channel, pool.seats);
    let mut finished_seen: u64 = 0;
    let exit = loop {
        drain.settle().await;
        let role = GenerationRole::Serving;
        let step = CatchPanic::new(serve_step(pool, local, &role, &mut generation)).await;
        note_finished(&generation, &mut finished_seen, defects);
        match step {
            Ok(Flow::Continue) => {}
            Ok(Flow::HandOff) => {
                // The child left the slot with work on it.
                *idle_deaths = IdleDeaths::default();
                return SharedServed::Drains(Box::new(DrainingGeneration::of(generation)));
            }
            Ok(Flow::End(exit)) => break exit,
            Err(payload) => {
                let defect = SlotDefect::panicked(payload.as_ref());
                break GenerationExit::Lost(kill_at_defect(&mut generation, defect).await);
            }
        }
    };
    let life = match (generation.tasks_done, generation.occupant_count()) {
        (0, 0) => ChildLife::TookNothing,
        (_, _) => ChildLife::TookWork,
    };
    let exit_watch = generation.channel.exit_watch();
    let end = end_generation(pool, local, SlotRole::Serving, generation, exit).await;
    match &end {
        GenerationEnd::Ended(leave) => {
            idle_deaths.child_left(life, *leave, exit_watch.borrow().exit_seen());
        }
        // The slot counts its defects itself.
        GenerationEnd::Defect(_) => {}
    }
    SharedServed::Ended(end)
}

/// Start the defect count of the slot again when a task finished on the
/// child of `generation` since `finished_seen`, its count of the last
/// step.
fn note_finished(generation: &Generation, finished_seen: &mut u64, defects: &SharedSlotDefects) {
    if generation.tasks_done > *finished_seen {
        *finished_seen = generation.tasks_done;
        defects.task_finished();
    }
}

/// End the generation of slot `local` in `role` by `exit`: the end path of
/// its child, its occupants each with its end, and the release of its load
/// once the exit is seen. Returns why the child left, or the defect that
/// ended it.
async fn end_generation(
    pool: &Arc<SharedPoolShared>,
    local: usize,
    role: SlotRole,
    mut generation: Generation,
    exit: GenerationExit,
) -> GenerationEnd {
    // The runs of the child stay taken and live until its exit is seen: a
    // kill that was not delivered, or a loss whose exit is not seen, leaves
    // a child that may still run them.
    let occupants = generation.occupants();
    let killed = KilledChild {
        pid: generation.channel.pid(),
        runs: u32::try_from(generation.occupant_count()).unwrap_or(u32::MAX),
        stuck: generation.stuck_count(pool.kind),
    };
    match role {
        SlotRole::Serving => {
            pool.board.set(pool.first + local, SlotPhase::Retiring);
            pool.publish_load(local, Accepting::NotOpen, occupants);
        }
        SlotRole::Draining(pid) => {
            pool.publish_draining_load(local, pid, occupants);
        }
    }
    let exit_watch = generation.channel.exit_watch();
    let defect = generation.defect.take();
    let leave = match exit {
        GenerationExit::Retire(reason) => {
            retire(generation).await;
            leave_at_close(reason)
        }
        GenerationExit::AwaitOwnEnd => {
            end_child_that_ends_itself(generation).await;
            ChildLeave::For(ReplaceReason::CoreStopped)
        }
        GenerationExit::Lost(lost) => {
            // Every defect sets `defect` and kills the child: the runs end
            // as at a loss by a defect, not by a kill of the worker.
            let lost = match &defect {
                Some(_) => ChildLost {
                    cause: LossCause::SlotDefect,
                    ..lost
                },
                None => lost,
            };
            let leave = leave_at_loss(&generation.kill, &lost);
            lose_child(pool, generation, lost).await;
            leave
        }
    };
    pool.board
        .keep_killed_until_exit(pool.first + local, killed, exit_watch.clone());
    pool.release_after_exit(local, role, occupants, exit_watch);
    match defect {
        Some(defect) => GenerationEnd::Defect(defect),
        None => GenerationEnd::Ended(leave),
    }
}

/// Why a child that closed for `reason` left its slot. Pure.
fn leave_at_close(reason: CloseReason) -> ChildLeave {
    match reason {
        CloseReason::TaskCount => ChildLeave::For(ReplaceReason::TaskCount),
        CloseReason::MemoryLimit => ChildLeave::For(ReplaceReason::MemoryLimit),
        CloseReason::PoolStopping => ChildLeave::AtPoolStop,
        CloseReason::SecondCancel => ChildLeave::For(ReplaceReason::SecondCancel),
        CloseReason::LoopBlocked => ChildLeave::For(ReplaceReason::LoopBlocked),
        CloseReason::LeftoverWork => ChildLeave::For(ReplaceReason::LeftoverWork),
        CloseReason::ClaimLost { .. } => ChildLeave::For(ReplaceReason::ClaimLost),
        CloseReason::AtDeadline { .. } => ChildLeave::For(ReplaceReason::AtDeadline),
        CloseReason::WakeUpStuck { .. } => ChildLeave::For(ReplaceReason::WakeUpStuck),
        CloseReason::EndsItself => ChildLeave::For(ReplaceReason::CoreStopped),
    }
}

/// Why a child lost by `lost` left its slot: by the cause of the kill that
/// the worker sent, else by the loss cause. A child that was killed because
/// no run in it had time left leaves for the reason that it closed for. Pure.
fn leave_at_loss(kill: &KillSent, lost: &ChildLost) -> ChildLeave {
    let reason = match kill {
        KillSent::NotSent => return ChildLeave::For(reason_of_loss(lost)),
        KillSent::Sent { reason, .. } => reason,
    };
    match reason {
        KillReason::BlockedLoop(_) => ChildLeave::For(ReplaceReason::LoopBlocked),
        KillReason::Backstop { .. } => ChildLeave::For(ReplaceReason::AtDeadline),
        KillReason::PastDeadlines(closed_for) => leave_at_close(*closed_for),
        KillReason::MaxDrainTime => ChildLeave::For(ReplaceReason::DrainTimeReached),
        KillReason::SlotDefect => ChildLeave::For(ReplaceReason::SlotDefect),
        KillReason::DrainDeadline | KillReason::RegistryClosed | KillReason::SendFailed => {
            ChildLeave::For(ReplaceReason::KilledByParent)
        }
    }
}

/// One step of a generation in `role`: take runs (a serving generation
/// only), decide its end or its move to the drain, or act on the next
/// event.
async fn serve_step(
    pool: &SharedPoolShared,
    local: usize,
    role: &GenerationRole,
    generation: &mut Generation,
) -> Flow {
    cancel_wake_ups_at_stop(pool, generation).await;
    tell_runs_of_stop(pool, generation).await;
    match role {
        GenerationRole::Serving => {
            pull_runs(pool, local, generation).await;
            publish_serving(pool, local, generation);
            note_ready(pool, generation);
        }
        GenerationRole::Draining => publish_draining(pool, local, generation),
    }
    match after_change(pool, role, generation).await {
        Flow::Continue => match role {
            GenerationRole::Serving => publish_serving(pool, local, generation),
            GenerationRole::Draining => publish_draining(pool, local, generation),
        },
        ended @ (Flow::HandOff | Flow::End(_)) => return ended,
    }
    match next_event(pool, local, generation).await {
        SlotEvent::Frame(wait) => on_wait(pool, local, generation, wait).await,
        SlotEvent::Wake => Flow::Continue,
        SlotEvent::CancelRequest => {
            send_cancels(pool.kind, generation).await;
            Flow::Continue
        }
        SlotEvent::WakeUpSignal => {
            forward_wake_up_signals(generation).await;
            Flow::Continue
        }
        // The next step closes the child and tells its occupants.
        SlotEvent::PoolStopping => Flow::Continue,
        SlotEvent::DrainDeadline => {
            let task_ids = generation.runs.task_ids();
            tracing::warn!(
                pid = generation.channel.pid().get(),
                tasks = ?task_ids,
                "killing a shared child that still runs tasks at the drain deadline",
            );
            pool.drain_kills.note(task_ids);
            send_kill(generation, KillReason::DrainDeadline).await;
            Flow::Continue
        }
        SlotEvent::DrainTimeLimit => {
            tracing::warn!(
                pid = generation.channel.pid().get(),
                tasks = ?generation.runs.task_ids(),
                "killing a draining shared child at its max_drain_time; the tasks that are not \
                 stuck end as its neighbours",
            );
            send_kill(generation, KillReason::MaxDrainTime).await;
            Flow::Continue
        }
    }
}

/// After a panic while the child served: note the defect, kill the child,
/// wait for its exit, and describe its end with the defect as its cause
/// (Python `_clear_slot`).
async fn kill_at_defect(generation: &mut Generation, defect: SlotDefect) -> ChildLost {
    generation.defect = Some(defect);
    send_kill(generation, KillReason::SlotDefect).await;
    let kill_wait = generation.channel.kill_wait();
    let _ = generation.channel.wait_exit(kill_wait).await;
    generation.channel.lost_for(LossCause::SlotDefect)
}

/// Publish the phase of the child that the slot serves on the board, and
/// its load to placement.
fn publish_serving(pool: &SharedPoolShared, local: usize, generation: &Generation) {
    let pid = generation.channel.pid();
    let runs = u32::try_from(generation.occupant_count()).unwrap_or(u32::MAX);
    let phase = match generation.service {
        ChildService::Open => SlotPhase::Serving { pid, runs },
        ChildService::Closing(_) => SlotPhase::Closing { pid, runs },
    };
    pool.board.set(pool.first + local, phase);
    pool.publish_load(local, generation.accepting(), generation.occupants());
}

/// Publish the occupants of the child that drains beside the child of the
/// slot: its own entry on the board and in placement, never the entry of
/// the child that the slot serves.
fn publish_draining(pool: &SharedPoolShared, local: usize, generation: &Generation) {
    let pid = generation.channel.pid();
    let runs = u32::try_from(generation.occupant_count()).unwrap_or(u32::MAX);
    let drain = generation.drain_of(pool.kind);
    pool.board
        .set_draining_runs(pool.first + local, pid, runs, drain);
    pool.publish_draining_load(local, pid, generation.occupants());
}

/// The first time in a generation that the child is open with a free seat,
/// after its load is published: note the ready child on the board once, so
/// the claim loop runs a pass that places a task on it.
fn note_ready(pool: &SharedPoolShared, generation: &mut Generation) {
    let open_with_free_seat =
        generation.accepting() == Accepting::Open && generation.has_free_seat(pool.seats);
    match (generation.ready, open_with_free_seat) {
        (ReadyNotice::Pending, true) => {
            pool.board.note_child_ready();
            generation.ready = ReadyNotice::Noted;
        }
        (ReadyNotice::Pending, false) | (ReadyNotice::Noted, _) => {}
    }
}

/// When the wait for the next frame of a generation that starts at `now` ends
/// with no frame: at the first due time of its backstops and of the report
/// bounds of its wake-ups, and at most [`CLOCK_LOOK_INTERVAL`] from now while
/// it has one. Once its child was killed, at the end of the kill wait after
/// the kill, which no frame moves. It reads every occupant only when a bound is
/// near ([`FirstBound`]).
fn frame_wait_ends_at(generation: &mut Generation, now: Instant) -> Option<Instant> {
    match &generation.kill {
        KillSent::NotSent => {
            let next_look = now + CLOCK_LOOK_INTERVAL;
            let backstops = generation
                .runs
                .iter()
                .filter_map(|seat| seat.attached.backstop.due_at());
            generation
                .first_backstop
                .due_until(next_look, backstops)
                .into_iter()
                .chain(generation.wake_ups.next_bound(next_look))
                .min()
        }
        KillSent::Sent { at, .. } => Some(*at + generation.channel.kill_wait()),
    }
}

/// The slot waited for its child from `asleep_at` to `awake_at`, with a look
/// at the clock due within [`CLOCK_LOOK_INTERVAL`]. When the wait took so long
/// that this process stood still, each bound of the child has its whole window
/// from `awake_at`.
fn note_stand_still(generation: &mut Generation, asleep_at: Instant, awake_at: Instant) {
    let waited = awake_at.saturating_duration_since(asleep_at);
    if waited < STOOD_STILL_AFTER {
        return;
    }
    tracing::warn!(
        pid = generation.channel.pid().get(),
        waited_ms = waited.as_millis(),
        tasks = generation.runs.count(),
        "the worker process stood still; the bounds of its shared child start again",
    );
    for (work, hold) in generation.runs.attached_with_work() {
        let moved = hold.backstop.after_stand_still(work, awake_at);
        hold.end_hold_with(moved);
        if let Some(due) = moved.due_at() {
            generation.first_backstop.note(due);
        }
    }
    generation.wake_ups.after_stand_still(awake_at);
}

/// Wait for the next frame, a backstop, the exit of a killed child, a
/// placement, the stop, the drain deadline, or the end of the child that
/// drains beside a serving child that closed and waits for the drain of its
/// slot.
async fn next_event(
    pool: &SharedPoolShared,
    local: usize,
    generation: &mut Generation,
) -> SlotEvent {
    let asleep_at = Instant::now();
    let bound = frame_wait_ends_at(generation, asleep_at)
        .map(|end| end.saturating_duration_since(asleep_at));
    let open = matches!(generation.service, ChildService::Open);
    let stop_not_told =
        generation.kill == KillSent::NotSent && generation.stop_notice == StopNotice::NotSent;
    let drain_kill = generation.kill == KillSent::NotSent && generation.occupant_count() > 0;
    let cancel_bell = generation.cancel_bell.clone();
    let wake_up_bell = generation.wake_ups.bell();
    let drain_kill_at = match generation.drain {
        DrainClock::Draining(clock) => Some(clock.kill_at),
        DrainClock::NotDraining => None,
    };
    let drain_limit = drain_kill && drain_kill_at.is_some();
    let event = tokio::select! {
        wait = generation.channel.await_frame(bound) => SlotEvent::Frame(wait),
        () = cancel_bell.rung(), if drain_kill => SlotEvent::CancelRequest,
        () = wake_up_bell.rung(), if drain_kill => SlotEvent::WakeUpSignal,
        () = pool.wakes[local].notified(), if open => SlotEvent::Wake,
        () = pool.board.stop.cancelled(), if stop_not_told => SlotEvent::PoolStopping,
        () = pool.board.failed.cancelled(), if stop_not_told => SlotEvent::PoolStopping,
        () = pool.board.drain_deadline.cancelled(), if drain_kill => SlotEvent::DrainDeadline,
        () = tokio::time::sleep_until(drain_kill_at.unwrap_or_else(Instant::now)), if drain_limit => {
            SlotEvent::DrainTimeLimit
        }
    };
    match (&generation.kill, bound) {
        (KillSent::NotSent, Some(_)) => note_stand_still(generation, asleep_at, Instant::now()),
        (KillSent::NotSent, None) | (KillSent::Sent { .. }, _) => {}
    }
    event
}

/// After every change: wait for the exit of a child that ends itself and
/// has no run, retire a closing child with no run, kill a closing child
/// with no run that has time left, or move a draining child that the slot
/// serves to the drain of its slot. The generation of a killed child goes
/// on until its loss.
async fn after_change(
    pool: &SharedPoolShared,
    role: &GenerationRole,
    generation: &mut Generation,
) -> Flow {
    if pool.board.not_serving() {
        generation.service.close_for_pool_stop();
    }
    note_drain(pool, generation);
    let ends_with_no_run =
        generation.child_after == ChildAfterFrame::EndsItself && generation.occupant_count() == 0;
    if ends_with_no_run {
        return Flow::End(GenerationExit::AwaitOwnEnd);
    }
    let reason = match generation.service {
        ChildService::Open => return Flow::Continue,
        ChildService::Closing(reason) => reason,
    };
    match (
        generation.occupant_count(),
        &generation.kill,
        generation.all_out_of_time(pool.kind),
    ) {
        (0, _, _) => Flow::End(GenerationExit::Retire(reason)),
        (_, KillSent::NotSent, true) => {
            kill_past_deadlines(generation, reason).await;
            Flow::Continue
        }
        (_, KillSent::NotSent, false) => hand_off_or_continue(role, pool.board.not_serving()),
        (_, KillSent::Sent { .. }, _) => Flow::Continue,
    }
}

/// Whether a closing child with an occupant that has time left, which was
/// not killed, moves to its own drain task: a child that the slot serves
/// moves when the pools still serve (`not_serving` false), so the slot boots
/// its replacement at once even while earlier closed children drain beside
/// it. A stuck occupant is not needed for the move: a closing child takes no
/// new occupant, and while the slot task kept it the pool had no open seat
/// for the wake-ups that its occupants may wait for. Pure.
fn hand_off_or_continue(role: &GenerationRole, not_serving: bool) -> Flow {
    match (role, not_serving) {
        (GenerationRole::Serving, false) => Flow::HandOff,
        (GenerationRole::Serving, true) | (GenerationRole::Draining, _) => Flow::Continue,
    }
}

/// Start the drain clock of the child once a run of it is stuck (out of
/// time): from now, the child is killed at the `max_drain_time` of its pool
/// at the latest. The clock never moves: a second stuck run does not extend
/// it.
fn note_drain(pool: &SharedPoolShared, generation: &mut Generation) {
    let stuck = generation.stuck_count(pool.kind);
    match (generation.drain, stuck) {
        (DrainClock::NotDraining, 1..) => {
            let max_drain_time = pool.max_drain_time();
            let started_at = Instant::now();
            generation.drain = DrainClock::Draining(DrainClockRun {
                started_at,
                kill_at: started_at + max_drain_time,
            });
            tracing::warn!(
                pid = generation.channel.pid().get(),
                stuck,
                tasks = generation.runs.count(),
                max_drain_time_ms = max_drain_time.as_millis(),
                "a shared child drains: a task of it is stuck; it takes no new task and is \
                 killed when only stuck tasks remain, or at its max_drain_time",
            );
        }
        (DrainClock::NotDraining, 0) | (DrainClock::Draining(_), _) => {}
    }
}

/// End a child that said it ends itself and holds no run: wait for its exit
/// with no stop frame ([`ChildChannel::await_own_end`]), and log an end with
/// the core-stopped code.
async fn end_child_that_ends_itself(generation: Generation) {
    let pid = generation.channel.pid();
    let exit = generation.channel.await_own_end().await;
    match EndWithoutTask::of(exit) {
        EndWithoutTask::CoreStopped => log_core_stopped_child(pid),
        EndWithoutTask::MemoryLimit | EndWithoutTask::Other => {}
    }
}

/// Retire a child with no run: the stop frame, or the disposal of a child
/// that was killed, exited, or whose channel closed.
async fn retire(generation: Generation) {
    let ended = generation.kill != KillSent::NotSent
        || generation.channel.has_exited()
        || generation.channel.channel_closed();
    match ended {
        true => {
            let _ = generation.channel.dispose_lost().await;
        }
        false => {
            let _ = generation.channel.retire().await;
        }
    }
}

// ---------------------------------------------------------------------------
// Sending runs
// ---------------------------------------------------------------------------

/// Take the tasks that placement gives this slot and send each.
async fn pull_runs(pool: &SharedPoolShared, local: usize, generation: &mut Generation) {
    loop {
        let can_take =
            generation.accepting() == Accepting::Open && generation.has_free_seat(pool.seats);
        if !can_take {
            return;
        }
        publish_serving(pool, local, generation);
        match pool.take_for(local) {
            Take::Run(queued) => match *queued {
                QueuedSeatOccupant::Attempt(run) => send_run(pool, generation, run).await,
                QueuedSeatOccupant::WakeUp(wake_up) => {
                    send_wake_up(pool, generation, wake_up).await;
                }
            },
            Take::WakeOther(slot) => {
                pool.wakes[slot].notify_one();
                return;
            }
            Take::Nothing => return,
        }
    }
}

/// Hold the run for the runner beats, add it to the seats, and send its
/// frame. A closed registry refuses the run and kills the child; a failed
/// send kills the child.
async fn send_run(pool: &SharedPoolShared, generation: &mut Generation, queued: QueuedSeatRun) {
    let QueuedSeatRun {
        frame,
        output_limit,
        mut answer,
        log,
    } = queued;
    let run = RunRef {
        dispatch: frame.dispatch,
        task_id: frame.task_id,
    };
    let channel = &generation.channel;
    let child = SlotHeldChild::of(channel, &pool.spawner);
    let held = match pool.live.hold(
        AttemptFenceKey::new(frame.task_id, frame.claim_generation),
        generation.cancel_bell.clone(),
        Some(child),
    ) {
        Ok(held) => held,
        Err(RegistryClosed) => {
            tracing::error!(
                task_run_id = %frame.task_id,
                attempt = log.attempt.get(),
                workflow_run_id = log.step.run_field(),
                step_seq = log.step.seq_field(),
                trace_id = log.trace_id.log_field(),
                pid = channel.pid().get(),
                "the runner heartbeats failed closed; the task is not sent, and its child is killed",
            );
            answer.send(AttemptEnd::NotDispatched(
                NotRunCause::RunnerBeatsFailedClosed,
            ));
            send_kill(generation, KillReason::RegistryClosed).await;
            return;
        }
    };
    let held = admit_run(
        held,
        &generation.channel.admissions(),
        RunFenceFacts {
            occupant: AttemptOccupant::Shared {
                dispatch: frame.dispatch,
                task_id: frame.task_id,
            },
            claim_generation: frame.claim_generation,
            worker_id: frame.worker_id,
            attempt: frame.attempt,
            tree_root: frame.codec_root(),
            output_limit,
            step: log.step,
        },
    );
    answer.child_took_it(channel.pid());
    // The lease is computed right before the send (no wait between), so the
    // child's lease ends no later than the window of the beat watchdog.
    let run_lease = held.run_lease();
    let work = RunWork::of(&frame.work);
    let sent_at = Instant::now();
    generation.add_run(SeatRun {
        run,
        work,
        clock: BodyClock::From(sent_at),
        report: RunStopReport::NotReported,
        attached: RunHold {
            answer,
            beats: Beats::Held { dispatch: held },
            backstop: Backstop::after_send(work, sent_at),
            hold_record: HoldRecord::NotHeld,
            log,
        },
    });
    let parent_frame = ParentFrame::SharedRun {
        run: frame,
        run_lease,
    };
    let sent = generation.channel.send(&parent_frame).await;
    // The input is not kept once the frame is written.
    drop(parent_frame);
    match sent {
        Ok(()) => {}
        Err(SendFailure::Encode(error)) => {
            // Nothing reached the child: the frame failed in the slot's own
            // path, which is a defect (Python `_serve_slot`).
            tracing::error!(
                task_run_id = %run.task_id,
                attempt = log.attempt.get(),
                workflow_run_id = log.step.run_field(),
                step_seq = log.step.seq_field(),
                trace_id = log.trace_id.log_field(),
                error = %error,
                "a shared run frame could not be encoded: {error}",
            );
            generation.defect = Some(SlotDefect::frame_not_encoded(&error));
            send_kill(generation, KillReason::SlotDefect).await;
        }
        Err(failure @ (SendFailure::Write(_) | SendFailure::TimedOut)) => {
            tracing::warn!(
                task_run_id = %run.task_id,
                attempt = log.attempt.get(),
                workflow_run_id = log.step.run_field(),
                step_seq = log.step.seq_field(),
                trace_id = log.trace_id.log_field(),
                failure = %failure,
                "a shared run frame could not be sent",
            );
            send_kill(generation, KillReason::SendFailed).await;
        }
    }
}

/// Hold the wake-up `queued` in the registry of held wake-ups, add it to
/// the seats, and send its frame. A closed registry refuses it and kills
/// the child; a frame that cannot be encoded is a defect; a failed send
/// kills the child.
async fn send_wake_up(
    pool: &SharedPoolShared,
    generation: &mut Generation,
    queued: QueuedSeatWakeUp,
) {
    let key = WakeUpFenceKey::new(queued.frame.workflow_run_id, queued.frame.claim_generation);
    let pid = generation.channel.pid();
    let seat = HeldSeat {
        budget: pool.class,
        child: SlotHeldChild::of(&generation.channel, &pool.spawner),
        pid,
    };
    let frame = match generation.wake_ups.hold(&pool.wake_ups, seat, queued) {
        Ok(frame) => frame,
        Err(RegistryClosed) => {
            tracing::error!(
                workflow_run_id = %key.workflow_run_id,
                wake_up_generation = key.claim_generation,
                pid = pid.get(),
                "the runner heartbeats failed closed; the wake-up is not sent, and its child is \
                 killed",
            );
            send_kill(generation, KillReason::RegistryClosed).await;
            return;
        }
    };
    let sent = generation
        .channel
        .send(&frame)
        .await
        .map_err(|failure| WakeUpFrameNotSent { key, failure });
    after_send(
        generation,
        sent.map_err(FrameNotSent::OfWakeUp),
        SentFrames::WakeUpRun,
    )
    .await;
}

/// A frame that did not reach the child, by what it was for.
enum FrameNotSent {
    OfWakeUp(WakeUpFrameNotSent),
    OfRun { run: RunRef, failure: SendFailure },
}

impl FrameNotSent {
    /// The wake-up of the frame. Pure.
    fn wake_up(&self) -> Option<WakeUpFenceKey> {
        match self {
            Self::OfWakeUp(not_sent) => Some(not_sent.key),
            Self::OfRun { .. } => None,
        }
    }

    /// What the frame was for, in words. Pure.
    fn subject(&self) -> String {
        match self {
            Self::OfWakeUp(not_sent) => {
                format!(
                    "the wake-up of workflow run {}",
                    not_sent.key.workflow_run_id
                )
            }
            Self::OfRun { run, .. } => format!("task run {}", run.task_id),
        }
    }

    fn failure(self) -> SendFailure {
        match self {
            Self::OfWakeUp(not_sent) => not_sent.failure,
            Self::OfRun { failure, .. } => failure,
        }
    }
}

/// The frames that the slot sent to its child.
#[derive(Debug, Clone, Copy)]
enum SentFrames {
    /// The run frame of a wake-up.
    WakeUpRun,
    /// The linger signals that the worker routed to the wake-ups.
    LingerSignals,
    /// The cancels of the wake-ups at the worker's stop.
    WakeUpStopCancels,
    /// The notices of the worker's drain to the runs.
    StopNotices,
}

/// After `frames` went to the child: an encode failure is a defect of the
/// slot; a failed write kills the child.
async fn after_send(
    generation: &mut Generation,
    sent: Result<(), FrameNotSent>,
    frames: SentFrames,
) {
    let Err(not_sent) = sent else {
        return;
    };
    let (key, subject) = (not_sent.wake_up(), not_sent.subject());
    match not_sent.failure() {
        SendFailure::Encode(error) => {
            tracing::error!(
                workflow_run_id = key.map(|key| tracing::field::display(key.workflow_run_id)),
                wake_up_generation = key.map(|key| key.claim_generation),
                frames = ?frames,
                error = %error,
                "a frame of {subject} for a shared child could not be encoded: {error}",
            );
            generation.defect = Some(SlotDefect::frame_not_encoded(&error));
            send_kill(generation, KillReason::SlotDefect).await;
        }
        failure @ (SendFailure::Write(_) | SendFailure::TimedOut) => {
            tracing::warn!(
                workflow_run_id = key.map(|key| tracing::field::display(key.workflow_run_id)),
                wake_up_generation = key.map(|key| key.claim_generation),
                frames = ?frames,
                failure = %failure,
                "a frame of {subject} for a shared child could not be sent; killing the child",
            );
            send_kill(generation, KillReason::SendFailed).await;
        }
    }
}

/// Send the linger signals that the worker routed to the wake-ups of the
/// child, as frames.
async fn forward_wake_up_signals(generation: &mut Generation) {
    let sent = generation
        .wake_ups
        .forward_signals(&mut generation.channel)
        .await;
    after_send(
        generation,
        sent.map_err(FrameNotSent::OfWakeUp),
        SentFrames::LingerSignals,
    )
    .await;
}

/// Once the pools stop, send `cancel_wake_up` for the worker's stop once to
/// each running wake-up of the child: the child ends each and reports it.
async fn cancel_wake_ups_at_stop(pool: &SharedPoolShared, generation: &mut Generation) {
    if !pool.board.not_serving() || generation.kill != KillSent::NotSent {
        return;
    }
    let sent = generation
        .wake_ups
        .cancel_at_stop(&mut generation.channel)
        .await;
    after_send(
        generation,
        sent.map_err(FrameNotSent::OfWakeUp),
        SentFrames::WakeUpStopCancels,
    )
    .await;
}

/// Once the pools stop, close the child and tell each run of it once that
/// its worker drains (`cancel_run` with the cause `worker_draining`): its body
/// can see that, end, and give the run back. The runs of a child that was
/// closed before the stop are told too.
async fn tell_runs_of_stop(pool: &SharedPoolShared, generation: &mut Generation) {
    let due = pool.board.not_serving()
        && generation.kill == KillSent::NotSent
        && generation.stop_notice == StopNotice::NotSent;
    if !due {
        return;
    }
    generation.service.close_for_pool_stop();
    generation.stop_notice = StopNotice::Sent;
    let runs: Vec<RunRef> = generation.runs.iter().map(|seat| seat.run).collect();
    let sent = send_stop_notices(&mut generation.channel, &runs).await;
    after_send(generation, sent, SentFrames::StopNotices).await;
}

/// Sends the notice of the worker's drain to each run of `runs`.
///
/// Errors: [`FrameNotSent`] of the first notice that the child did not take.
async fn send_stop_notices(
    channel: &mut ChildChannel,
    runs: &[RunRef],
) -> Result<(), FrameNotSent> {
    for run in runs {
        let notice = ParentFrame::CancelRun {
            target: CancelTarget::Shared(*run),
            cause: CancelRunCause::WorkerDraining,
        };
        channel
            .send_notice(&notice)
            .await
            .map_err(|failure| FrameNotSent::OfRun { run: *run, failure })?;
    }
    Ok(())
}

/// Kill the child once: end the runner beats of every run, stop the
/// backstops, and send `SIGKILL` to its session. The loss that follows
/// ends every run.
async fn send_kill(generation: &mut Generation, reason: KillReason) {
    if generation.kill != KillSent::NotSent {
        return;
    }
    for hold in generation.runs.attached_mut() {
        hold.beats = Beats::Ended;
        hold.end_hold_with(Backstop::Done);
    }
    generation.wake_ups.end_holds();
    let _ = generation.channel.kill_for_caller().await;
    generation.kill = KillSent::Sent {
        reason,
        at: Instant::now(),
    };
}

/// Send `cancel_run` for each run of the child whose stop the slot takes
/// now, with its cause, while its stop is not reported
/// ([`SeatRuns::note_cancel_sent`]). A stop of a lost claim closes a
/// thread child of `kind` ([`ChildService::close_at_lost_claim`]). A frame
/// that cannot be encoded is a defect, and a send that fails kills the
/// child, as for a run frame.
async fn send_cancels(kind: SharedChildKind, generation: &mut Generation) {
    let requested: Vec<(RunRef, AttemptLog, StopCause)> = generation
        .runs
        .iter()
        .filter_map(|seat| match &seat.attached.beats {
            Beats::Held { dispatch } => match dispatch.take_stop() {
                StopTake::Requested(cause) => Some((seat.run, seat.attached.log, cause)),
                StopTake::NoRequest => None,
            },
            Beats::Ended => None,
        })
        .collect();
    for (requested_run, log, cause) in requested {
        let run = match generation
            .runs
            .note_cancel_sent(requested_run.dispatch, cause)
        {
            CancelSend::Send(run) => run,
            CancelSend::SendAfterEndPath { run, rearm } => {
                rearm_first_backstop(generation, run, rearm);
                run
            }
            CancelSend::Skip => {
                tracing::debug!(
                    task_run_id = %requested_run.task_id,
                    attempt = log.attempt.get(),
                    workflow_run_id = log.step.run_field(),
                    step_seq = log.step.seq_field(),
                    trace_id = log.trace_id.log_field(),
                    pid = generation.channel.pid().get(),
                    cause = ?cause,
                    "a stopped run is a refusal or is stopping already; no cancel is sent",
                );
                continue;
            }
        };
        log_stop_sent(run, log, cause, generation.channel.pid());
        if cause.is_claim_lost() {
            close_at_lost_claim(kind, generation, run, log);
        }
        let wire_cause = cause.as_cancel_run_cause();
        let sent = generation
            .channel
            .send(&ParentFrame::CancelRun {
                target: CancelTarget::Shared(run),
                cause: wire_cause,
            })
            .await;
        match sent {
            Ok(()) => {}
            Err(SendFailure::Encode(error)) => {
                tracing::error!(
                    task_run_id = %run.task_id,
                    attempt = log.attempt.get(),
                    workflow_run_id = log.step.run_field(),
                    step_seq = log.step.seq_field(),
                    trace_id = log.trace_id.log_field(),
                    error = %error,
                    "a cancel frame could not be encoded: {error}",
                );
                generation.defect = Some(SlotDefect::frame_not_encoded(&error));
                send_kill(generation, KillReason::SlotDefect).await;
                return;
            }
            Err(failure @ (SendFailure::Write(_) | SendFailure::TimedOut)) => {
                tracing::warn!(
                    task_run_id = %run.task_id,
                    attempt = log.attempt.get(),
                    workflow_run_id = log.step.run_field(),
                    step_seq = log.step.seq_field(),
                    trace_id = log.trace_id.log_field(),
                    failure = %failure,
                    "a cancel frame could not be sent; killing the child",
                );
                send_kill(generation, KillReason::SendFailed).await;
                return;
            }
        }
    }
}

/// Move the first backstop of run `run` by `rearm`, at the time now (T1, T2,
/// T6, T8): it is due no earlier than now plus the window, and its hold is
/// cleared.
fn rearm_first_backstop(generation: &mut Generation, run: RunRef, rearm: FirstRearm) {
    let now = Instant::now();
    let pid = generation.channel.pid().get();
    if let Some(hold) = generation.runs.attached_of(run.dispatch) {
        let held = HeldRun {
            run,
            log: hold.log,
            pid,
        };
        let rearmed = hold.backstop.rearmed(rearm, now);
        hold.backstop = rearmed;
        hold.hold_record.follow(rearmed, held);
        generation.note_backstop(rearmed);
    }
}

/// Close a thread child whose run `run` gets the stop of a lost claim, and
/// log the close when it changed the service.
fn close_at_lost_claim(
    kind: SharedChildKind,
    generation: &mut Generation,
    run: RunRef,
    log: AttemptLog,
) {
    let before = generation.service;
    generation.service.close_at_lost_claim(kind, run);
    if before == ChildService::Open && generation.service != before {
        tracing::warn!(
            task_run_id = %run.task_id,
            attempt = log.attempt.get(),
            workflow_run_id = log.step.run_field(),
            step_seq = log.step.seq_field(),
            trace_id = log.trace_id.log_field(),
            pid = generation.channel.pid().get(),
            "closing a shared thread child: a task lost its claim, and a thread cannot be \
             stopped; the child takes no new task and is killed when no task in it has time left",
        );
    }
}

/// Log the stop that the slot sends to the child for the run `run`.
fn log_stop_sent(run: RunRef, log: AttemptLog, cause: StopCause, pid: ProcessId) {
    match cause {
        StopCause::OperatorCancel
        | StopCause::WorkflowEnding
        | StopCause::WorkflowStopSteps
        | StopCause::RunCancel => tracing::info!(
            task_run_id = %run.task_id,
            attempt = log.attempt.get(),
            workflow_run_id = log.step.run_field(),
            step_seq = log.step.seq_field(),
            trace_id = log.trace_id.log_field(),
            pid = pid.get(),
            cause = ?cause,
            "a stop was requested for the task; sending the cancel to its child",
        ),
        StopCause::ClaimLost => tracing::warn!(
            task_run_id = %run.task_id,
            attempt = log.attempt.get(),
            workflow_run_id = log.step.run_field(),
            step_seq = log.step.seq_field(),
            trace_id = log.trace_id.log_field(),
            pid = pid.get(),
            "the claim of the task is lost; sending the stop to its child",
        ),
    }
}

/// End one run with `end`: its beats end, and its answer goes out.
fn finish(seat: SeatRun<RunHold>, end: AttemptEnd) {
    let RunHold { answer, beats, .. } = seat.attached;
    drop(beats);
    answer.send(end);
}

// ---------------------------------------------------------------------------
// Frames
// ---------------------------------------------------------------------------

/// Act on what the wait for a frame gave, for the slot `local` of `pool`.
async fn on_wait(
    pool: &SharedPoolShared,
    local: usize,
    generation: &mut Generation,
    wait: FrameWait,
) -> Flow {
    match wait {
        FrameWait::Frame(frame) => match on_frame(pool, local, generation, frame).await {
            Ok(()) => Flow::Continue,
            Err(bad) => {
                tracing::error!(
                    pid = generation.channel.pid().get(),
                    error = %bad,
                    "a shared child sent a frame out of turn: {bad}; killing it",
                );
                Flow::End(GenerationExit::Lost(
                    generation.channel.discard_violating_child().await,
                ))
            }
        },
        FrameWait::Lost(lost) => Flow::End(GenerationExit::Lost(lost)),
        FrameWait::Expired => match &generation.kill {
            KillSent::NotSent => {
                note_wake_up_bounds(generation);
                run_backstops(generation).await;
                Flow::Continue
            }
            // The kill wait ended with no exit seen: the child can stay in an
            // uninterruptible wait, which keeps its socket open too.
            KillSent::Sent { .. } => Flow::End(GenerationExit::Lost(
                generation.channel.lost_for(LossCause::KilledByParent),
            )),
        },
    }
}

/// Mark stuck each wake-up of the child whose report bound passed, and
/// close the child: it drains.
fn note_wake_up_bounds(generation: &mut Generation) {
    for key in generation.wake_ups.note_bounds(Instant::now()) {
        tracing::error!(
            workflow_run_id = %key.workflow_run_id,
            wake_up_generation = key.claim_generation,
            pid = generation.channel.pid().get(),
            "a wake-up of a shared child sent no end within its time limit, its cancel grace and \
             the report margin; it is stuck, and its child drains",
        );
        generation.service.close_for_stop(CloseReason::WakeUpStuck {
            workflow_run_id: key.workflow_run_id,
        });
    }
}

/// A frame that names no run of the frame rules, or a frame of another
/// child kind.
#[derive(Debug, thiserror::Error)]
enum BadFrame {
    #[error(transparent)]
    OutOfTurn(FrameOutOfTurn),
    #[error(transparent)]
    WakeUpOutOfTurn(WakeUpOutOfTurn),
    #[error("a shared child sent a {0} frame")]
    WrongKind(&'static str),
}

/// Apply one frame of the child to its runs.
async fn on_frame(
    pool: &SharedPoolShared,
    local: usize,
    generation: &mut Generation,
    frame: ChildFrame,
) -> Result<(), BadFrame> {
    let pid = generation.channel.pid().get();
    match frame {
        ChildFrame::SharedResult(result) => match on_result(pool, local, generation, result)? {
            ResultStep::Ended => Ok(()),
            ResultStep::SeatDefect { run, detail } => {
                kill_at_reported_failure(generation, run, &detail).await;
                Ok(())
            }
        },
        ChildFrame::DeadlineFired(run) => {
            let timeout = generation
                .runs
                .note_deadline(run)
                .map_err(BadFrame::OutOfTurn)?;
            let log = generation
                .runs
                .get(run.dispatch)
                .map(|seat| seat.attached.log);
            tracing::info!(
                task_run_id = %run.task_id,
                attempt = log.map(|log| log.attempt.get()),
                workflow_run_id = log.and_then(|log| log.step.run_field()),
                step_seq = log.and_then(|log| log.step.seq_field()),
                trace_id = log.and_then(|log| log.trace_id.log_field()),
                timeout_micros = timeout.get(),
                pid,
                "a task reached its timeout_micros",
            );
            let before = generation.service;
            generation.service.close_at_deadline(pool.kind, run);
            if before == ChildService::Open && generation.service != before {
                tracing::warn!(
                    task_run_id = %run.task_id,
                    attempt = log.map(|log| log.attempt.get()),
                    workflow_run_id = log.and_then(|log| log.step.run_field()),
                    step_seq = log.and_then(|log| log.step.seq_field()),
                    trace_id = log.and_then(|log| log.trace_id.log_field()),
                    pid,
                    "closing a shared thread child: a task passed its deadline, and a thread \
                     cannot be cancelled; the child is killed when no task in it has time left",
                );
            }
            Ok(())
        }
        ChildFrame::SecondCancel(run) => {
            on_stop_report(generation, &StopReportFrame::SecondCancel(run))
        }
        ChildFrame::CancelFired(run) => {
            let applied = generation
                .runs
                .note_cancel_fired(run)
                .map_err(BadFrame::OutOfTurn)?;
            let cause = applied.cause;
            rearm_first_backstop(generation, run, applied.rearm);
            let log = generation
                .runs
                .get(run.dispatch)
                .map(|seat| seat.attached.log);
            tracing::debug!(
                task_run_id = %run.task_id,
                attempt = log.map(|log| log.attempt.get()),
                workflow_run_id = log.and_then(|log| log.step.run_field()),
                step_seq = log.and_then(|log| log.step.seq_field()),
                trace_id = log.and_then(|log| log.trace_id.log_field()),
                pid,
                cause = ?cause,
                "the child gave the stop to the task",
            );
            Ok(())
        }
        ChildFrame::RunStuck(stuck) => {
            on_stop_report(generation, &StopReportFrame::RunStuck(stuck))
        }
        ChildFrame::LeftoverCancel(cancel) => {
            on_stop_report(generation, &StopReportFrame::LeftoverCancel(cancel))
        }
        ChildFrame::LeftoverStuck(stuck) => {
            on_stop_report(generation, &StopReportFrame::LeftoverStuck(stuck))
        }
        ChildFrame::EndProgress(progress) => on_end_progress(generation, &progress),
        ChildFrame::HostSeat(seat) => on_host_seat(generation, &seat),
        ChildFrame::DeadlineMoved(moved) => {
            let rearm = generation
                .runs
                .note_deadline_moved(&moved)
                .map_err(BadFrame::OutOfTurn)?;
            rearm_first_backstop(generation, moved.run, rearm);
            Ok(())
        }
        ChildFrame::LoopBlocked(report) => {
            let blocked = generation
                .runs
                .blocked_loop(report)
                .map_err(BadFrame::OutOfTurn)?;
            on_loop_blocked(generation, blocked).await;
            Ok(())
        }
        ChildFrame::Ready(_) => Err(BadFrame::WrongKind("ready")),
        ChildFrame::BootFailed(_) => Err(BadFrame::WrongKind("boot_failed")),
        ChildFrame::Result(_) => Err(BadFrame::WrongKind("result")),
        ChildFrame::BodyReturned(_) => Err(BadFrame::WrongKind("body_returned")),
        ChildFrame::LeftWorkEnded(_) => Err(BadFrame::WrongKind("left_work_ended")),
        ChildFrame::LeftWorkStuck(_) => Err(BadFrame::WrongKind("left_work_stuck")),
        ChildFrame::RunCancelled(_) => Err(BadFrame::WrongKind("run_cancelled")),
        ChildFrame::IsolatedEndPath(_) => Err(BadFrame::WrongKind("isolated_end_path")),
        ChildFrame::HandlerStats(_) => Err(BadFrame::WrongKind("handler_stats")),
        ChildFrame::NoticeEvents(_) => Err(BadFrame::WrongKind("notice_events")),
        ChildFrame::FeedWritten => Err(BadFrame::WrongKind("feed_written")),
        ChildFrame::AttemptCall(_) => Err(BadFrame::WrongKind("attempt_call")),
        ChildFrame::WakeUpEnded(ended) => {
            on_wake_up_report(pool, local, generation, WakeUpReport::Ended(ended))
        }
        ChildFrame::WakeUpEndNotWritten(not_written) => on_wake_up_report(
            pool,
            local,
            generation,
            WakeUpReport::EndNotWritten(not_written),
        ),
        ChildFrame::WakeUpCodeMissing(missing) => {
            on_wake_up_report(pool, local, generation, WakeUpReport::CodeMissing(missing))
        }
        ChildFrame::WakeUpStuck(stuck) => {
            on_wake_up_report(pool, local, generation, WakeUpReport::Stuck(stuck))
        }
    }
}

/// Act on the blocked event loop that the child reported: close the child,
/// and kill it. A child that the backstop of a run killed before the report
/// was read keeps its one kill, and the report is the cause of it, because it
/// names what held the loop. After every other kill the report changes
/// nothing.
async fn on_loop_blocked(generation: &mut Generation, blocked: BlockedLoop) {
    match &mut generation.kill {
        KillSent::NotSent => {
            generation.service.close_for_stop(CloseReason::LoopBlocked);
            tracing::error!(
                pid = generation.channel.pid().get(),
                blocked_micros = blocked.blocked_micros,
                holder = ?blocked.holder,
                location = %blocked.location,
                tasks = generation.runs.count(),
                "the event loop of a shared child did not turn at {}; killing the child",
                blocked.location,
            );
            send_kill(generation, KillReason::BlockedLoop(blocked)).await;
        }
        KillSent::Sent {
            reason: reason @ KillReason::Backstop { .. },
            ..
        } => {
            tracing::error!(
                pid = generation.channel.pid().get(),
                blocked_micros = blocked.blocked_micros,
                holder = ?blocked.holder,
                location = %blocked.location,
                tasks = generation.runs.count(),
                "the event loop of a shared child did not turn at {}; the child was killed as frozen \
                 before its report was read",
                blocked.location,
            );
            *reason = KillReason::BlockedLoop(blocked);
        }
        KillSent::Sent {
            reason:
                KillReason::BlockedLoop(_)
                | KillReason::DrainDeadline
                | KillReason::PastDeadlines(_)
                | KillReason::MaxDrainTime
                | KillReason::RegistryClosed
                | KillReason::SendFailed
                | KillReason::SlotDefect,
            ..
        } => {}
    }
}

/// Apply a report of a wake-up of the child: an end frees its seat and
/// counts as a finished occupant, as a run's end does; a stuck wake-up
/// closes the child, which drains.
fn on_wake_up_report(
    pool: &SharedPoolShared,
    local: usize,
    generation: &mut Generation,
    report: WakeUpReport,
) -> Result<(), BadFrame> {
    let step = generation
        .wake_ups
        .on_report(report)
        .map_err(BadFrame::WakeUpOutOfTurn)?;
    match step {
        WakeUpStep::Ended { rss, child } => {
            pool.board
                .note_rss(pool.first + local, generation.channel.pid(), rss);
            note_occupant_finished(pool, generation, rss, child);
        }
        WakeUpStep::Stuck { key } => {
            tracing::error!(
                workflow_run_id = %key.workflow_run_id,
                wake_up_generation = key.claim_generation,
                pid = generation.channel.pid().get(),
                "a wake-up of a shared child did not stop within its cancel grace; its child \
                 drains",
            );
            generation.service.close_for_stop(CloseReason::WakeUpStuck {
                workflow_run_id: key.workflow_run_id,
            });
        }
    }
    Ok(())
}

/// One occupant of the child finished, with the RSS and the service of its
/// end frame: note a child that ends itself, count the occupant, and close
/// the child at a recycle limit.
fn note_occupant_finished(
    pool: &SharedPoolShared,
    generation: &mut Generation,
    rss: RssReading,
    child: ChildAfterFrame,
) {
    generation.child_after = match (generation.child_after, child) {
        (ChildAfterFrame::EndsItself, _) | (_, ChildAfterFrame::EndsItself) => {
            ChildAfterFrame::EndsItself
        }
        (ChildAfterFrame::ServesOn, ChildAfterFrame::ServesOn) => ChildAfterFrame::ServesOn,
    };
    if generation.child_after == ChildAfterFrame::EndsItself {
        generation.service.close_for_stop(CloseReason::EndsItself);
    }
    generation.tasks_done = generation.tasks_done.saturating_add(1);
    let recycle = shared_recycle(
        pool.config.tasks_per_child,
        pool.config.memory_per_child,
        generation.tasks_done,
        rss,
    );
    generation.service.close_after_task(recycle);
}

/// Record the end-path progress of a run, and move its first backstop.
fn on_end_progress(
    generation: &mut Generation,
    progress: &EndProgressFrame,
) -> Result<(), BadFrame> {
    let rearm = generation
        .runs
        .note_end_progress(progress)
        .map_err(BadFrame::OutOfTurn)?;
    rearm_first_backstop(generation, progress.run, rearm);
    let log = generation
        .runs
        .get(progress.run.dispatch)
        .map(|seat| seat.attached.log);
    tracing::debug!(
        task_run_id = %progress.run.task_id,
        attempt = log.map(|log| log.attempt.get()),
        workflow_run_id = log.and_then(|log| log.step.run_field()),
        step_seq = log.and_then(|log| log.step.seq_field()),
        trace_id = log.and_then(|log| log.trace_id.log_field()),
        pid = generation.channel.pid().get(),
        work = progress.work.get(),
        "the end path of a task reported its work",
    );
    Ok(())
}

/// Record how the start of the seat of a run stands, and move its first
/// backstop.
fn on_host_seat(generation: &mut Generation, seat: &HostSeatFrame) -> Result<(), BadFrame> {
    let AttemptOccupant::Shared { dispatch, task_id } = seat.occupant else {
        return Err(BadFrame::WrongKind("host_seat of an isolated run"));
    };
    let run = RunRef { dispatch, task_id };
    let rearm = generation
        .runs
        .note_host_seat(run, seat.report, Instant::now())
        .map_err(BadFrame::OutOfTurn)?;
    rearm_first_backstop(generation, run, rearm);
    Ok(())
}

/// What a result frame of a run of the slot gave.
enum ResultStep {
    /// The run ended and was answered.
    Ended,
    /// The child reported a failure of its own worker code for the run
    /// `run` (`detail`): a seat defect, which the slot ends by a kill.
    SeatDefect { run: RunRef, detail: FailureDetail },
}

/// A run of the slot `local` ended: note the RSS of its frame on the board,
/// answer it, count it, note a child that ends itself, and close the child
/// at a recycle limit. A run end that the child reports as a failure of its
/// own worker code answers nothing: it is a seat defect.
fn on_result(
    pool: &SharedPoolShared,
    local: usize,
    generation: &mut Generation,
    result: SharedResultFrame,
) -> Result<ResultStep, BadFrame> {
    let rss = result.rss;
    let child = result.child;
    pool.board
        .note_rss(pool.first + local, generation.channel.pid(), rss);
    match generation
        .runs
        .end_run(result)
        .map_err(BadFrame::OutOfTurn)?
    {
        RunResult::Ended(seat, end) => {
            finish(seat, end);
            note_occupant_finished(pool, generation, rss, child);
            Ok(ResultStep::Ended)
        }
        RunResult::SeatDefect { run, detail } => Ok(ResultStep::SeatDefect { run, detail }),
    }
}

/// After a run end that the child reported as a failure of its own worker
/// code (`detail`, for the run `run`): a seat defect. The slot notes the
/// defect and kills the child (a child that said it ends itself is killed
/// too: the kill only bounds its own exit); the loss that follows ends
/// every occupant of the child with seat end 25 and the exit facts of the
/// child's exit.
async fn kill_at_reported_failure(
    generation: &mut Generation,
    run: RunRef,
    detail: &FailureDetail,
) {
    let log = generation
        .runs
        .get(run.dispatch)
        .map(|seat| seat.attached.log);
    tracing::error!(
        task_run_id = %run.task_id,
        attempt = log.map(|log| log.attempt.get()),
        workflow_run_id = log.and_then(|log| log.step.run_field()),
        step_seq = log.and_then(|log| log.step.seq_field()),
        trace_id = log.and_then(|log| log.trace_id.log_field()),
        pid = generation.channel.pid().get(),
        occupants = generation.occupant_count(),
        detail = detail.as_str(),
        "the child reported a failure of its worker code for a task: a seat defect; the child \
         is killed and every occupant ends with its exit",
    );
    generation.defect = Some(SlotDefect::reported_by_child(detail));
    send_kill(generation, KillReason::SlotDefect).await;
}

/// Record a step of the stop of an async run, and close the child.
fn on_stop_report(generation: &mut Generation, report: &StopReportFrame) -> Result<(), BadFrame> {
    let pid = generation.channel.pid().get();
    let run = report.run();
    let step = generation
        .runs
        .note_stop_report(report)
        .map_err(BadFrame::OutOfTurn)?;
    let log = generation
        .runs
        .get(run.dispatch)
        .map(|seat| seat.attached.log);
    match step {
        StopStep::Close(reason) => {
            generation.service.close_for_stop(reason);
            tracing::warn!(
                task_run_id = %run.task_id,
                attempt = log.map(|log| log.attempt.get()),
                workflow_run_id = log.and_then(|log| log.step.run_field()),
                step_seq = log.and_then(|log| log.step.seq_field()),
                trace_id = log.and_then(|log| log.trace_id.log_field()),
                pid,
                report = ?report,
                "closing a shared child: {reason}",
            );
        }
        StopStep::Recorded => {
            tracing::debug!(
                task_run_id = %run.task_id,
                attempt = log.map(|log| log.attempt.get()),
                workflow_run_id = log.and_then(|log| log.step.run_field()),
                step_seq = log.and_then(|log| log.step.seq_field()),
                trace_id = log.and_then(|log| log.trace_id.log_field()),
                pid,
                report = ?report,
                "a task returned, and the work it left is stuck; it ends with what it returned",
            );
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Backstops
// ---------------------------------------------------------------------------

/// What the log line of a backstop kill says about the end path of its run.
enum EndPathLog {
    /// The child had reported the end path of the run, with this count.
    Reported {
        work: u64,
    },
    NotReported,
}

/// Act on every backstop that came due: kill a frozen child, hold for the
/// frames that it is writing, or wait more ([`check_due_backstop`]).
async fn run_backstops(generation: &mut Generation) {
    let now = Instant::now();
    let pid = generation.channel.pid().get();
    let reception = generation.channel.reception();
    let mut due = Vec::new();
    for seat in generation.runs.iter() {
        let backstop = seat.attached.backstop;
        if backstop.due_at().is_some_and(|at| at <= now) {
            let end_path = match &seat.report {
                RunStopReport::EndPathReported { work } => {
                    EndPathLog::Reported { work: work.get() }
                }
                RunStopReport::NotReported
                | RunStopReport::DeadlineReported
                | RunStopReport::SecondCancelReported
                | RunStopReport::StuckReported
                | RunStopReport::LeftoverCancelReported { .. }
                | RunStopReport::LeftoverStuckReported { .. }
                | RunStopReport::CancelRequested { .. }
                | RunStopReport::CancelReported { .. }
                | RunStopReport::CancelSecondReported { .. }
                | RunStopReport::CancelStuckReported { .. }
                | RunStopReport::CancelDeadlineReported { .. } => EndPathLog::NotReported,
            };
            due.push((
                seat.run,
                seat.attached.log,
                end_path,
                check_due_backstop(backstop, seat.work, &seat.report, reception, now),
            ));
        }
    }
    for (run, log, end_path, check) in due {
        let next = match check {
            DueCheck::KillChild => {
                log_backstop_kill(generation, run, log, &end_path);
                send_kill(generation, KillReason::Backstop { run }).await;
                return;
            }
            DueCheck::Next(next) => next,
        };
        if let Some(hold) = generation.runs.attached_of(run.dispatch) {
            hold.backstop = next;
            hold.hold_record.follow(next, HeldRun { run, log, pid });
            generation.note_backstop(next);
        }
    }
}

/// Log the kill of a child by the backstop of run `run`.
fn log_backstop_kill(generation: &Generation, run: RunRef, log: AttemptLog, end_path: &EndPathLog) {
    match end_path {
        EndPathLog::Reported { work } => tracing::warn!(
            task_run_id = %run.task_id,
            attempt = log.attempt.get(),
            workflow_run_id = log.step.run_field(),
            step_seq = log.step.seq_field(),
            trace_id = log.trace_id.log_field(),
            pid = generation.channel.pid().get(),
            work,
            "the end path of a task reported no new work for its window past the first \
             backstop of the task; killing its shared child with every task of it",
        ),
        EndPathLog::NotReported => tracing::warn!(
            task_run_id = %run.task_id,
            attempt = log.attempt.get(),
            workflow_run_id = log.step.run_field(),
            step_seq = log.step.seq_field(),
            trace_id = log.trace_id.log_field(),
            pid = generation.channel.pid().get(),
            "a task passed its backstop, and its shared child reported neither the due \
             step of its stop nor its end; killing the child with every task of it",
        ),
    }
}

// ---------------------------------------------------------------------------
// Ends of a child
// ---------------------------------------------------------------------------

/// Kill a closing child once no run in it has time left (only stuck runs
/// remain). `reason` is why it closed.
async fn kill_past_deadlines(generation: &mut Generation, reason: CloseReason) {
    tracing::warn!(
        pid = generation.channel.pid().get(),
        tasks = generation.runs.count(),
        "killing a shared child: no task in it has time left; {reason}",
    );
    send_kill(generation, KillReason::PastDeadlines(reason)).await;
}

/// End every occupant of a lost child (Python `_lose_shared_child`,
/// `_end_all_runs`): a run of a lost claim now, every other one with the exit
/// of the child ([`end_with_exit`]) once none of the code of the child can
/// still write ([`PoolBoard::settle_loss`]).
///
/// A child that held no run and ended with
/// [`ChildExitCode::CoreStopped`](crate::worker::executor::protocol::ChildExitCode)
/// is logged at error level once its exit is seen; every other loss logs a
/// warning.
///
/// [`PoolBoard::settle_loss`]: super::board::PoolBoard::settle_loss
async fn lose_child(pool: &SharedPoolShared, mut generation: Generation, lost: ChildLost) {
    let pid = generation.channel.pid();
    let held = generation.occupant_count();
    match held {
        0 => {}
        _ => warn_lost_shared_child(pid, held, &lost),
    }
    end_leases(&mut generation);
    let mut loss = SharedLoss::of(pool.kind, &generation);
    let (claim_lost, seats): (Vec<SeatRun<RunHold>>, Vec<SeatRun<RunHold>>) = generation
        .runs
        .drain()
        .into_iter()
        .partition(|seat| seat.report.stop_sent() == RunStopSent::Sent(StopCause::ClaimLost));
    loss.note_own_ends(claim_lost.len());
    for seat in claim_lost {
        // Nothing is written for a lost claim, so its end waits for no exit.
        finish(seat, AttemptEnd::ClaimLost(claim_lost_end(&loss.killed)));
    }
    let wake_ups = generation.wake_ups.drain();
    if !(seats.is_empty() && wake_ups.is_empty()) {
        pool.board
            .settle_loss(lost, generation.channel.exit_watch(), move |lost| {
                end_with_exit(loss, seats, wake_ups, lost);
            });
    }
    let exit = generation.channel.dispose_lost().await;
    match (held, EndWithoutTask::of(exit)) {
        (0, EndWithoutTask::CoreStopped) => log_core_stopped_child(pid),
        (0, EndWithoutTask::Other) => warn_lost_shared_child(pid, held, &lost),
        (_, EndWithoutTask::CoreStopped | EndWithoutTask::MemoryLimit | EndWithoutTask::Other) => {}
    }
}

/// End the beats and the leases of every occupant of a child: it gets no
/// lease any more, so its last lease ends, also when its exit is not seen.
fn end_leases(generation: &mut Generation) {
    for hold in generation.runs.attached_mut() {
        hold.beats = Beats::Ended;
    }
    generation.wake_ups.end_holds();
}

/// What the end of the occupants of a lost shared child reads of the loss.
/// It is taken at the loss and does not change after, also when the exit of
/// the child is seen later.
#[derive(Debug, Clone)]
struct SharedLoss {
    kind: SharedChildKind,
    /// The run that closed the child at its deadline, if one did.
    closer: CloseCulprit,
    /// The kill that the worker sent to the child, if any.
    killed: KillSent,
    /// The occupants that the child had besides the ones that end with its
    /// exit: the ones that ended before the loss, and the runs with an end of
    /// their own at it.
    occupants_done: u64,
    /// When the child was lost: whether an occupant passed its own limit is
    /// read at this time.
    lost_at: Instant,
}

impl SharedLoss {
    /// The loss of the child of `generation`, a child of `kind`, now.
    fn of(kind: SharedChildKind, generation: &Generation) -> Self {
        Self {
            kind,
            closer: generation.service.close_culprit(),
            killed: generation.kill.clone(),
            occupants_done: generation.tasks_done,
            lost_at: Instant::now(),
        }
    }

    /// `ended` occupants of the child ended by their own facts at the loss:
    /// an occupant that ends with the exit was not alone in the child.
    fn note_own_ends(&mut self, ended: usize) {
        let ended = u64::try_from(ended).unwrap_or(u64::MAX);
        self.occupants_done = self.occupants_done.saturating_add(ended);
    }

    /// The run whose backstop killed the frozen child, if one did: it is
    /// stuck. Pure.
    fn backstop(&self) -> Option<RunRef> {
        match &self.killed {
            KillSent::Sent {
                reason: KillReason::Backstop { run },
                ..
            } => Some(*run),
            KillSent::Sent {
                reason:
                    KillReason::BlockedLoop(_)
                    | KillReason::DrainDeadline
                    | KillReason::PastDeadlines(_)
                    | KillReason::MaxDrainTime
                    | KillReason::RegistryClosed
                    | KillReason::SendFailed
                    | KillReason::SlotDefect,
                ..
            }
            | KillSent::NotSent => None,
        }
    }
}

/// How a run of a lost claim ended with its child, by the kill that the
/// worker sent to it. Pure.
fn claim_lost_end(killed: &KillSent) -> LostClaimEnd {
    match killed {
        KillSent::Sent { .. } => LostClaimEnd::ChildKilled,
        KillSent::NotSent => LostClaimEnd::ChildLost,
    }
}

/// The culprit that the holder of a blocked loop is for the classification of
/// the exit. Pure.
fn culprit_of(holder: LoopHolder) -> BlockedLoopCulprit {
    match holder {
        LoopHolder::Run(run) => BlockedLoopCulprit::Named(run.task_id),
        LoopHolder::WakeUp { workflow_run_id } => BlockedLoopCulprit::Named(workflow_run_id),
        LoopHolder::Unknown => BlockedLoopCulprit::Unknown,
    }
}

/// The trigger of the exit of a shared child lost by `lost`: by the cause of
/// the kill that the worker sent to it (`killed`), with what the child
/// reported of a blocked loop, else by the cause of the loss. Pure.
fn trigger_of_shared_exit(
    killed: &KillSent,
    lost: &ChildLost,
) -> (
    ChildExitTrigger,
    Option<super::child_exit::BlockedLoopCause>,
) {
    let exit_facts = exit_facts_of(lost);
    let reason = match killed {
        KillSent::NotSent => return (trigger_of_loss(lost), None),
        KillSent::Sent { reason, .. } => reason,
    };
    match reason {
        KillReason::BlockedLoop(blocked) => (
            ChildExitTrigger::BlockedEventLoop {
                culprit: culprit_of(blocked.holder),
                exit_facts,
            },
            Some(super::child_exit::BlockedLoopCause {
                blocked_micros: blocked.blocked_micros,
                location: blocked.location.clone(),
            }),
        ),
        KillReason::Backstop { .. } | KillReason::PastDeadlines(_) | KillReason::MaxDrainTime => {
            (ChildExitTrigger::DrainingKill { exit_facts }, None)
        }
        KillReason::DrainDeadline | KillReason::RegistryClosed => {
            (ChildExitTrigger::WorkerShutdown { exit_facts }, None)
        }
        KillReason::SlotDefect => (ChildExitTrigger::SeatDefect { exit_facts }, None),
        KillReason::SendFailed => (ChildExitTrigger::UnexpectedDeath { exit_facts }, None),
    }
}

/// The execution mode of the children of a shared pool of `kind`. Pure.
const fn mode_of(kind: SharedChildKind) -> ExecutionMode {
    match kind {
        SharedChildKind::Async => ExecutionMode::SharedAsync,
        SharedChildKind::Thread => ExecutionMode::SharedThread,
    }
}

/// End the runs `seats` and the wake-ups `wake_ups` of a shared child by its
/// loss `loss`, whose final exit `lost` holds: a run whose body returned ends
/// with what it returned; every other run and every wake-up is an occupant of
/// the exit, and each gets its share of one report of the exit.
fn end_with_exit(
    mut loss: SharedLoss,
    seats: Vec<SeatRun<RunHold>>,
    wake_ups: Vec<SeatWakeUp>,
    lost: &ChildLost,
) {
    let mut occupants = Vec::with_capacity(seats.len());
    let mut occupant_seats = Vec::with_capacity(seats.len());
    for seat in seats {
        match own_end_at_exit(&seat.report, &loss.killed) {
            Some(end) => {
                loss.note_own_ends(1);
                finish(seat, end);
            }
            None => {
                occupants.push(slot_occupant(&seat, &loss));
                occupant_seats.push(seat);
            }
        }
    }
    if occupant_seats.is_empty() && wake_ups.is_empty() {
        return;
    }
    let wake_up_occupants = wake_ups
        .iter()
        .map(|wake_up| wake_up.occupant(loss.lost_at))
        .collect();
    let (trigger, blocked_loop) = trigger_of_shared_exit(&loss.killed, lost);
    let report = ChildExitReport::new_with_blocked_loop(
        mode_of(loss.kind),
        loss.occupants_done,
        trigger,
        occupants,
        wake_up_occupants,
        lost,
        blocked_loop,
    );
    for seat in occupant_seats {
        let share = ChildExitReport::share_of(&report, seat.run.task_id);
        finish(seat, AttemptEnd::LostWithChild(share));
    }
    finish_with_exit(wake_ups, &report);
}

/// The end of a run at the exit of its child that is its own, if it has
/// one: what a body returned before its left work was reported, or the end
/// of a lost claim that the parent sent the stop of (no write depends on
/// it). Pure.
fn own_end_at_exit(report: &RunStopReport, killed: &KillSent) -> Option<AttemptEnd> {
    match (report, report.stop_sent()) {
        (
            RunStopReport::LeftoverCancelReported { returned }
            | RunStopReport::LeftoverStuckReported { returned },
            _,
        ) => match AttemptEnd::returned(returned.clone()) {
            ReportedEnd::Attempt(end) => Some(end),
            // A body that ran reports its result envelope; a failure of the
            // child's worker code in its place ends the run with the exit.
            ReportedEnd::SeatDefect(_) => None,
        },
        (_, RunStopSent::Sent(StopCause::ClaimLost)) => {
            Some(AttemptEnd::ClaimLost(claim_lost_end(killed)))
        }
        (
            _,
            RunStopSent::NotSent
            | RunStopSent::Sent(
                StopCause::OperatorCancel
                | StopCause::WorkflowEnding
                | StopCause::WorkflowStopSteps
                | StopCause::RunCancel,
            ),
        ) => None,
    }
}

/// The run `seat` of a shared child as an occupant of the exit of the child
/// lost by `loss`: stuck when it is out of time or its backstop killed the
/// frozen child; stop requested when the parent sent it the stop of a stop
/// request; past its own timeout when its deadline had passed at the loss.
/// Pure.
fn slot_occupant<P>(seat: &SeatRun<P>, loss: &SharedLoss) -> SlotOccupant {
    let is_stop_requested = match seat.report.stop_sent() {
        RunStopSent::Sent(
            StopCause::OperatorCancel
            | StopCause::WorkflowEnding
            | StopCause::WorkflowStopSteps
            | StopCause::RunCancel,
        ) => true,
        RunStopSent::Sent(StopCause::ClaimLost) | RunStopSent::NotSent => false,
    };
    let own_timeout_passed = match deadline_state(seat, loss.closer, loss.lost_at) {
        DeadlineState::Passed | DeadlineState::Culprit => true,
        DeadlineState::Pending => false,
    };
    SlotOccupant {
        task_run_id: seat.run.task_id,
        stuck: stuck_at_loss(seat, loss),
        is_stop_requested,
        own_timeout_passed,
    }
}

/// Whether the run `seat` was stuck when its child was lost by `loss`: it was
/// out of time, or its backstop killed the frozen child. A run whose end path
/// the child had reported was stuck after the return of its body. Pure.
fn stuck_at_loss<P>(seat: &SeatRun<P>, loss: &SharedLoss) -> AttemptStuck {
    if seat.report.out_of_time(loss.kind) {
        return AttemptStuck::InBody;
    }
    if loss.backstop() != Some(seat.run) {
        return AttemptStuck::NotStuck;
    }
    match &seat.report {
        RunStopReport::EndPathReported { .. } => AttemptStuck::AfterReturn,
        RunStopReport::NotReported
        | RunStopReport::DeadlineReported
        | RunStopReport::SecondCancelReported
        | RunStopReport::StuckReported
        | RunStopReport::LeftoverCancelReported { .. }
        | RunStopReport::LeftoverStuckReported { .. }
        | RunStopReport::CancelRequested { .. }
        | RunStopReport::CancelReported { .. }
        | RunStopReport::CancelSecondReported { .. }
        | RunStopReport::CancelStuckReported { .. }
        | RunStopReport::CancelDeadlineReported { .. } => AttemptStuck::InBody,
    }
}

/// The warning of a lost shared child.
fn warn_lost_shared_child(pid: ProcessId, held: usize, lost: &ChildLost) {
    tracing::warn!(
        pid = pid.get(),
        tasks = held,
        lost = %lost,
        "lost a shared child",
    );
}

#[cfg(test)]
mod replace_reason_tests {
    use super::*;
    use crate::worker::executor::supervisor::PartialFrame;
    use perennial_core_model::core::reported_work::DispatchNumber;

    fn run() -> RunRef {
        RunRef {
            dispatch: DispatchNumber::new(1).unwrap(),
            task_id: uuid::Uuid::nil(),
        }
    }

    fn lost(cause: LossCause) -> ChildLost {
        ChildLost {
            cause,
            exit: ChildExit::ExitUnknown,
            partial: PartialFrame::NoneAtHand,
            pid: ProcessId::new(42).unwrap(),
        }
    }

    /// The kill of the worker for `reason`.
    fn killed_for(reason: KillReason) -> KillSent {
        KillSent::Sent {
            reason,
            at: Instant::now(),
        }
    }

    fn blocked_by(holder: LoopHolder) -> KillReason {
        KillReason::BlockedLoop(BlockedLoop {
            holder,
            blocked_micros: 5_200_000,
            location: perennial_core_model::core::reported_work::BlockedWhere::cut("holder"),
        })
    }

    #[test]
    fn each_close_reason_but_the_pool_stop_is_a_replacement() {
        let cases = [
            (
                CloseReason::TaskCount,
                ChildLeave::For(ReplaceReason::TaskCount),
            ),
            (
                CloseReason::MemoryLimit,
                ChildLeave::For(ReplaceReason::MemoryLimit),
            ),
            (CloseReason::PoolStopping, ChildLeave::AtPoolStop),
            (
                CloseReason::SecondCancel,
                ChildLeave::For(ReplaceReason::SecondCancel),
            ),
            (
                CloseReason::LoopBlocked,
                ChildLeave::For(ReplaceReason::LoopBlocked),
            ),
            (
                CloseReason::LeftoverWork,
                ChildLeave::For(ReplaceReason::LeftoverWork),
            ),
            (
                CloseReason::AtDeadline { culprit: run() },
                ChildLeave::For(ReplaceReason::AtDeadline),
            ),
            (
                CloseReason::ClaimLost { run: run() },
                ChildLeave::For(ReplaceReason::ClaimLost),
            ),
            (
                CloseReason::WakeUpStuck {
                    workflow_run_id: uuid::Uuid::from_u128(9),
                },
                ChildLeave::For(ReplaceReason::WakeUpStuck),
            ),
        ];
        for (reason, leave) in cases {
            assert_eq!(leave_at_close(reason), leave, "{reason:?}");
        }
    }

    #[test]
    fn a_kill_of_the_worker_names_its_own_reason() {
        let killed = lost(LossCause::KilledByParent);
        let cases = [
            (blocked_by(LoopHolder::Unknown), ReplaceReason::LoopBlocked),
            (
                KillReason::Backstop { run: run() },
                ReplaceReason::AtDeadline,
            ),
            (
                KillReason::PastDeadlines(CloseReason::AtDeadline { culprit: run() }),
                ReplaceReason::AtDeadline,
            ),
            (
                KillReason::PastDeadlines(CloseReason::SecondCancel),
                ReplaceReason::SecondCancel,
            ),
            (KillReason::MaxDrainTime, ReplaceReason::DrainTimeReached),
            (KillReason::SlotDefect, ReplaceReason::SlotDefect),
            (KillReason::DrainDeadline, ReplaceReason::KilledByParent),
            (KillReason::RegistryClosed, ReplaceReason::KilledByParent),
            (KillReason::SendFailed, ReplaceReason::KilledByParent),
        ];
        for (kill, reason) in cases {
            assert_eq!(
                leave_at_loss(&killed_for(kill.clone()), &killed),
                ChildLeave::For(reason),
                "{kill:?}"
            );
        }
    }

    /// The trigger of a kill at a blocked loop names the task run or the
    /// workflow run that held the loop, and none for an unknown holder.
    #[test]
    fn a_blocked_loop_kill_names_the_run_or_the_wake_up_that_held_it() {
        let killed = lost(LossCause::KilledByParent);
        let workflow_run_id = uuid::Uuid::from_u128(500);
        let culprit_and_cause =
            |holder| match trigger_of_shared_exit(&killed_for(blocked_by(holder)), &killed) {
                (ChildExitTrigger::BlockedEventLoop { culprit, .. }, cause) => (culprit, cause),
                other => panic!("expected a blocked event loop, got {other:?}"),
            };

        let expected_cause = Some(super::super::child_exit::BlockedLoopCause {
            blocked_micros: 5_200_000,
            location: perennial_core_model::core::reported_work::BlockedWhere::cut("holder"),
        });
        assert_eq!(
            culprit_and_cause(LoopHolder::Run(run())),
            (
                BlockedLoopCulprit::Named(run().task_id),
                expected_cause.clone()
            )
        );
        assert_eq!(
            culprit_and_cause(LoopHolder::WakeUp { workflow_run_id }),
            (
                BlockedLoopCulprit::Named(workflow_run_id),
                expected_cause.clone()
            )
        );
        assert_eq!(
            culprit_and_cause(LoopHolder::Unknown),
            (BlockedLoopCulprit::Unknown, expected_cause)
        );
    }

    #[test]
    fn a_loss_with_no_kill_is_its_loss_cause() {
        let died = lost(LossCause::ChildDied);
        let violated = lost(LossCause::ProtocolViolation);

        assert_eq!(
            leave_at_loss(&KillSent::NotSent, &died),
            ChildLeave::For(ReplaceReason::ChildDied)
        );
        assert_eq!(
            leave_at_loss(&KillSent::NotSent, &violated),
            ChildLeave::For(ReplaceReason::ProtocolViolation)
        );
    }
}

#[cfg(test)]
mod end_path_slot_tests;

#[cfg(test)]
mod exit_end_tests;
