//! The slots of a test runtime: each runs one begun attempt on a child in this
//! process ([`InProcessChild`]), by the rules of the slots of a worker.
//!
//! The route of the attempt ([`dispatch_route`]), its run frame, the calls of
//! its body, the reading of the reports of its seat and its end are those of a
//! worker ([`super::isolated`], [`super::shared_slot`]). Two things differ, and
//! neither changes an end:
//! - a child has one seat and takes one run;
//! - the stop request of a run is found by a poll ([`STOP_POLL_INTERVAL`]). A
//!   worker hears of it by a notice, and polls after each beat.
//!
//! The time of a run is real time: its timeout and its grace pass on the clock
//! of this process.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use tokio::task::JoinHandle;
use tokio::time::{interval_at, Instant, MissedTickBehavior};
use tokio_util::sync::{CancellationToken, DropGuard};

use super::dispatch::{AttemptEnd, Claimed, ClaimedTask};
use super::pool::run_frame_of;
use super::route::{dispatch_route, DispatchRoute, IsolatedCancelStop, IsolatedDeadline};
use super::seat_runs::SharedChildKind;
use super::shared::shared_run_frame_of;
use super::{isolated, shared_slot};
use crate::worker::cancel_router::{
    reconcile_held_dispatches, AttemptFenceKey, AttemptStopPoller, CancelBell, HeldDispatch,
    LiveDispatches, StopCause, StopTake,
};
use crate::worker::executor::child_host::{
    ChildHostExit, ChildRuntime, FromChild, InProcessChild, StoppedChild,
};
use crate::worker::executor::protocol::{
    AttemptOccupant, ParentFrame, ProcessId, RunFrame, SharedRunFrame, TaskInputText,
};
use crate::worker::executor::supervisor::channel::PartialFrame;
use crate::worker::executor::supervisor::exit::ReapedExit;
use crate::worker::executor::supervisor::{
    admit_run, Admissions, AttemptCalls, AttemptRoute, ChildExit, ChildLost, LossCause,
    RunFenceFacts,
};
use perennial_core_db::process_runtime::ProcessRuntimeRefusal;
use perennial_core_durable::host::running_body::wake_up_host::SeatThreadRefused;
use perennial_core_durable::host::AppCode;
use perennial_core_model::core::logged_step::LoggedStep;
use perennial_core_model::core::reported_work::DispatchNumber;
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::core::task::OutputLimit;
use perennial_core_store::broker::claim_plan::ClaimPlan;

/// How often a slot reads whether a stop request reached its run. Engine
/// tuning: a stop reaches a body this long after its commit at most. A shorter
/// time only reads more often.
const STOP_POLL_INTERVAL: Duration = Duration::from_millis(50);

/// One begun attempt for a child in this process.
pub(crate) struct InProcessAttempt {
    pub(crate) claimed: Claimed,
    /// The code of the app of the attempt.
    pub(crate) code: Arc<AppCode>,
    /// The worker that holds the claim of the attempt.
    pub(crate) worker_id: i32,
    /// What runs the calls of the body.
    pub(crate) calls: Arc<dyn AttemptCalls>,
}

/// Why an attempt got no child. No code of the attempt ran.
#[derive(Debug, thiserror::Error)]
pub(crate) enum ChildNotStarted {
    #[error("the runtime of the child did not start: {0}")]
    Runtime(ProcessRuntimeRefusal),
    #[error("the child did not start: {0}")]
    SeatThread(SeatThreadRefused),
}

/// The slots of a test runtime: one for each kind of child. A slot keeps the
/// runtime of its child between two runs.
#[derive(Default)]
pub(crate) struct InProcessSlots {
    idle: Mutex<HashMap<ExecutionMode, ChildRuntime>>,
}

impl InProcessSlots {
    fn lock(&self) -> MutexGuard<'_, HashMap<ExecutionMode, ChildRuntime>> {
        // A poisoned lock means a panic while it was held; the map is still a
        // valid value.
        self.idle.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Runs `attempt` on a child of its route, and gives its end, as the pools
    /// of a worker do. `stops` reads the stop request of the attempt.
    ///
    /// When this future is dropped before the end, the child is ended as at a
    /// kill, and the attempt stays begun.
    ///
    /// Errors: [`ChildNotStarted`].
    pub(crate) async fn run<P: AttemptStopPoller + 'static>(
        &self,
        attempt: InProcessAttempt,
        stops: Arc<P>,
    ) -> Result<AttemptEnd, ChildNotStarted> {
        let InProcessAttempt {
            claimed: Claimed { task, input },
            code,
            worker_id,
            calls,
        } = attempt;
        let run = RoutedRun::of(&task, input, worker_id);
        let kind = run.child_kind();
        let admissions = Admissions::default();
        let child = self.start_child(kind, code, calls, &admissions)?;
        let mut slot = InProcessSlot {
            child,
            stops: RunStops::hold(
                run.fence(task.log().step, task.options.output_limit()),
                &admissions,
                stops,
            ),
        };
        let over = match run {
            RoutedRun::Isolated {
                frame,
                deadline,
                cancel_stop,
            } => isolated::in_process::run_to_end(&mut slot, frame, deadline, cancel_stop).await,
            RoutedRun::Shared { kind, frame } => {
                shared_slot::in_process::run_to_end(&mut slot, kind, frame).await
            }
        };
        self.leave(kind, slot, over.child).await;
        Ok(over.end)
    }

    /// Ends the runtime of each child: what a body left on it ends.
    pub(crate) fn end(&self) {
        self.lock().clear();
    }

    /// A child of the kind `kind` for one run.
    fn start_child(
        &self,
        kind: ExecutionMode,
        code: Arc<AppCode>,
        calls: Arc<dyn AttemptCalls>,
        admissions: &Admissions,
    ) -> Result<InProcessChild, ChildNotStarted> {
        let kept = self.lock().remove(&kind);
        let runtime = match kept {
            Some(runtime) => runtime,
            None => ChildRuntime::start().map_err(ChildNotStarted::Runtime)?,
        };
        InProcessChild::start(
            runtime,
            kind,
            code,
            AttemptRoute::Served(calls),
            admissions.clone(),
        )
        .map_err(ChildNotStarted::SeatThread)
    }

    /// Ends the hold of the run that ended on `slot`, then stops or ends its
    /// child of the kind `kind`.
    async fn leave(&self, kind: ExecutionMode, slot: InProcessSlot, child_after: ChildAfterRun) {
        let InProcessSlot { child, stops } = slot;
        stops.end().await;
        match child_after {
            ChildAfterRun::Ended => drop(child),
            ChildAfterRun::ServesOn => match child.stop().await {
                StoppedChild::KeepsItsRuntime(runtime) => {
                    let _none_was_kept = self.lock().insert(kind, runtime);
                }
                StoppedChild::Ended => {}
            },
        }
    }
}

/// A begun attempt with its route: the frame for its seat, and what the parent
/// holds of an isolated run.
enum RoutedRun {
    Isolated {
        frame: RunFrame,
        deadline: IsolatedDeadline,
        cancel_stop: IsolatedCancelStop,
    },
    Shared {
        kind: SharedChildKind,
        frame: SharedRunFrame,
    },
}

impl RoutedRun {
    /// The run of `task` on a worker with children of each kind. Pure.
    fn of(task: &ClaimedTask, input: TaskInputText, worker_id: i32) -> Self {
        let each_kind = ClaimPlan::for_children(1, 1, 1);
        let route =
            dispatch_route(task.execution, each_kind, &task.options).unwrap_or_else(|unserved| {
                unreachable!("a worker with children of each kind serves each class: {unserved}")
            });
        let shared = |kind, input, work| Self::Shared {
            kind,
            frame: shared_run_frame_of(first_dispatch(), task, input, work, worker_id),
        };
        match route {
            DispatchRoute::Isolated {
                work,
                deadline,
                cancel_stop,
            } => Self::Isolated {
                frame: run_frame_of(task, input, work, worker_id),
                deadline,
                cancel_stop,
            },
            DispatchRoute::SharedAsync(work) => shared(SharedChildKind::Async, input, work),
            DispatchRoute::SharedThread(work) => shared(SharedChildKind::Thread, input, work),
        }
    }

    /// The kind of child that takes the run. Pure.
    fn child_kind(&self) -> ExecutionMode {
        match self {
            Self::Isolated { .. } => ExecutionMode::Isolated,
            Self::Shared {
                kind: SharedChildKind::Async,
                ..
            } => ExecutionMode::SharedAsync,
            Self::Shared {
                kind: SharedChildKind::Thread,
                ..
            } => ExecutionMode::SharedThread,
        }
    }

    /// The facts of the run that its calls run with; `step` names its step in the log
    /// lines. Pure.
    fn fence(&self, step: LoggedStep, output_limit: OutputLimit) -> RunFenceFacts {
        match self {
            Self::Isolated { frame, .. } => RunFenceFacts {
                occupant: AttemptOccupant::Isolated {
                    task_id: frame.task_id,
                    claim_generation: frame.claim_generation,
                },
                claim_generation: frame.claim_generation,
                worker_id: frame.worker_id,
                attempt: frame.attempt,
                tree_root: frame.codec_root(),
                output_limit,
                step,
            },
            Self::Shared { frame, .. } => RunFenceFacts {
                occupant: AttemptOccupant::Shared {
                    dispatch: frame.dispatch,
                    task_id: frame.task_id,
                },
                claim_generation: frame.claim_generation,
                worker_id: frame.worker_id,
                attempt: frame.attempt,
                tree_root: frame.codec_root(),
                output_limit,
                step,
            },
        }
    }
}

/// The run number of the one run of a shared child. Pure.
fn first_dispatch() -> DispatchNumber {
    DispatchNumber::new(1).unwrap_or_else(|| unreachable!("a run number starts at 1"))
}

/// The slot of one run: its child, and the stop request of the run.
pub(super) struct InProcessSlot {
    child: InProcessChild,
    stops: RunStops,
}

/// What a slot waits for while its run is in flight.
pub(super) enum SlotEvent {
    FromChild(FromChild),
    /// A stop reached the run, for this cause.
    StopRequested(StopCause),
    /// The bound of the wait passed.
    Expired,
}

impl InProcessSlot {
    /// Gives `frame` to the child.
    pub(super) async fn send(&self, frame: ParentFrame) {
        self.child.send(frame).await;
    }

    /// The next event of the run, or the end of the wait at `until`. The child
    /// is asked first, so a run that ended has its end.
    pub(super) async fn next(&mut self, until: Option<Instant>) -> SlotEvent {
        tokio::select! {
            biased;
            from_child = self.child.next() => SlotEvent::FromChild(from_child),
            cause = self.stops.next() => SlotEvent::StopRequested(cause),
            () = passed(until) => SlotEvent::Expired,
        }
    }
}

/// Waits until `until`; with none, for ever.
async fn passed(until: Option<Instant>) {
    match until {
        Some(until) => tokio::time::sleep_until(until).await,
        None => std::future::pending().await,
    }
}

/// How a run ended on its slot, and what comes of its child.
pub(super) struct RunOver {
    pub(super) end: AttemptEnd,
    pub(super) child: ChildAfterRun,
}

/// What a worker does with the child of a run that ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ChildAfterRun {
    /// The child takes its next run.
    ServesOn,
    /// The child is killed, or it is replaced because cancelled code ran in
    /// it.
    Ended,
}

/// The loss of a child that its slot killed for `cause`: the exit is the one
/// of a killed process. Pure.
pub(super) fn killed_child(cause: LossCause) -> ChildLost {
    lost_child(cause, ReapedExit::KilledBySignal(libc::SIGKILL))
}

/// The loss of a child that ended itself with `exit`. Pure.
pub(super) fn exited_child(exit: ChildHostExit) -> ChildLost {
    lost_child(
        LossCause::ChildDied,
        ReapedExit::ExitedWith(exit.exit_code()),
    )
}

/// The loss of a child process that a signal ended, and no slot killed it: the
/// crash of a child that a test asks for. Pure.
pub(crate) fn child_ended_by_signal() -> ChildLost {
    lost_child(
        LossCause::ChildDied,
        ReapedExit::KilledBySignal(libc::SIGKILL),
    )
}

fn lost_child(cause: LossCause, exit: ReapedExit) -> ChildLost {
    ChildLost {
        cause,
        exit: ChildExit::Reaped(exit),
        partial: PartialFrame::NoneAtHand,
        pid: ProcessId::new(std::process::id())
            .expect("the OS gives a process a pid from 1 to the largest pid_t"),
    }
}

/// The stop request of the run of a slot: the dispatch of the run, held as a
/// worker holds it, and the poll that finds its stop.
struct RunStops {
    bell: CancelBell,
    held: HeldDispatch,
    /// Ends the poll, also when the slot is dropped.
    ended: DropGuard,
    poll: JoinHandle<()>,
}

impl RunStops {
    /// Holds the run of `facts`, and polls its stop through `poller`. While it
    /// is held, `admissions` lets its calls run.
    fn hold<P: AttemptStopPoller + 'static>(
        facts: RunFenceFacts,
        admissions: &Admissions,
        poller: Arc<P>,
    ) -> Self {
        let live = LiveDispatches::default();
        let bell = CancelBell::default();
        let key = AttemptFenceKey::new(facts.occupant.task_id(), facts.claim_generation);
        let held = live
            .hold(key, bell.clone(), None)
            .unwrap_or_else(|closed| unreachable!("a new registry holds a dispatch: {closed}"));
        let ended = CancellationToken::new();
        Self {
            bell,
            held: admit_run(held, admissions, facts),
            poll: tokio::spawn(poll_stops(live, poller, ended.clone())),
            ended: ended.drop_guard(),
        }
    }

    /// The stop of the run, once it is found. A run has one stop at most.
    /// Cancel safe.
    async fn next(&mut self) -> StopCause {
        loop {
            self.bell.rung().await;
            match self.held.take_stop() {
                StopTake::Requested(cause) => return cause,
                StopTake::NoRequest => {}
            }
        }
    }

    /// The run ended: its later calls do not run, and no poll of it runs on.
    async fn end(self) {
        let Self {
            bell: _,
            held,
            ended,
            poll,
        } = self;
        drop(held);
        drop(ended);
        // The poll neither fails nor panics; a poll that is in flight ends first.
        let _poll_ended = poll.await;
    }
}

/// Reads the stop states of the dispatches of `live` through `poller` every
/// [`STOP_POLL_INTERVAL`] until `ended`, and routes each stop that it finds, as
/// the stop notice router of a worker does after a beat.
async fn poll_stops<P: AttemptStopPoller>(
    live: LiveDispatches,
    poller: Arc<P>,
    ended: CancellationToken,
) {
    let mut ticks = interval_at(Instant::now() + STOP_POLL_INTERVAL, STOP_POLL_INTERVAL);
    ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            biased;
            () = ended.cancelled() => return,
            _tick_time = ticks.tick() => {}
        }
        match reconcile_held_dispatches(&live, poller.as_ref()).await {
            Ok(_routed) => {}
            Err(error) => tracing::warn!(
                %error,
                "the poll of the stop request of a running attempt failed ({error}); it is polled \
                 again"
            ),
        }
    }
}
