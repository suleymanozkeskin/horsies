//! The wake-ups on the seats of a shared child: each `shared_run_wake_up`
//! takes one seat of the child, as a task run does, and runs on the child's
//! runtime inside the wake-up host, with the shared seat's time limit code
//! (17) for a time limit in its own code.
//!
//! - The seat is taken before the wake-up starts and freed before its end
//!   frame is queued, so a `stop` or a new occupant that the parent sends
//!   after it read the end finds the seat free.
//! - A wake-up whose body did not stop keeps its seat until the process ends,
//!   and so it counts for the run lease: its work can still run. The parent
//!   sends such a child no `stop` and no new occupant for that seat; it kills
//!   it.
//! - The control frames of a wake-up (`cancel_wake_up` and the linger
//!   frames) go to the host of the wake-up that they name, by its run and
//!   generation; a frame of a wake-up that ended is ignored.
//! - A child whose init frame gave no database runs no wake-up: the frame
//!   is a bad parent frame.
//! - The body of a wake-up on a thread seat runs on a blocking thread of
//!   the runtime (it is a blocking function); on an async seat it runs as a
//!   task of the runtime.
//! - A wake-up whose engine panicked outside its body sends no end: its
//!   seat notes the panic on the core stop watch of the child, whose serve
//!   loop then ends the child (the core of the child stopped). A panic of the
//!   seat before or after the engine ends the child in the same way.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use tokio::sync::mpsc;
use uuid::Uuid;

use super::panic::CatchPanic;
use super::run::HostContext;
use super::seats::{take_seat, CoreStopWatch};
use super::wake_up_seat::{
    give_signal, run_wake_up_turn, tell_commits, ChildWakeUpCore, TurnEnd, WakeUpDatabase,
    WakeUpKey, WakeUpSeat, WAKE_UP_CONTROL_SIGNALS,
};
use crate::worker::executor::protocol::{ChildFrame, WakeUpFrame};
use perennial_core_durable::host::running_body::wake_up_host::{
    WakeUpControlSignal, WakeUpEnginePanic,
};
use perennial_core_model::core::reported_work::DispatchNumber;

/// Whether a shared child took a wake-up on a seat.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SeatStart {
    Started,
    /// The parent sent more occupants than seats, or the child has no
    /// database: a bad parent frame.
    Refused,
}

/// The kind of the seats of a shared child.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SharedSeatKind {
    Async,
    Thread,
}

impl SharedSeatKind {
    /// The seat of a wake-up of dispatch `dispatch` on a seat of this kind.
    /// Pure.
    const fn seat(self, dispatch: DispatchNumber) -> WakeUpSeat {
        match self {
            Self::Async => WakeUpSeat::SharedAsync(dispatch),
            Self::Thread => WakeUpSeat::SharedThread(dispatch),
        }
    }
}

/// The wake-ups that run on the seats of a shared child, by run and
/// generation, with the sender of each one's control signals. At most the
/// seats of the child.
#[derive(Clone)]
pub(super) struct SeatWakeUpHosts {
    hosts: Arc<Mutex<HashMap<WakeUpKey, mpsc::Sender<WakeUpControlSignal>>>>,
    /// The kind of the child's seats.
    seat_kind: SharedSeatKind,
    /// The watch that a seat whose engine panicked tells.
    core_stop: CoreStopWatch,
}

impl SeatWakeUpHosts {
    pub(super) fn new(seat_kind: SharedSeatKind, core_stop: CoreStopWatch) -> Self {
        Self {
            hosts: Arc::new(Mutex::new(HashMap::new())),
            seat_kind,
            core_stop,
        }
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<WakeUpKey, mpsc::Sender<WakeUpControlSignal>>> {
        // A poisoned lock means a panic while it was held; the map is valid.
        self.hosts.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Starts the wake-up `frame`, dispatch `dispatch`, on a seat of the
    /// child of `context`, whose `seats` seats `in_flight` counts.
    pub(super) fn start(
        &self,
        context: &HostContext,
        in_flight: &Arc<AtomicUsize>,
        seats: usize,
        dispatch: DispatchNumber,
        frame: WakeUpFrame,
    ) -> SeatStart {
        let core = match &context.wake_ups {
            WakeUpDatabase::NoDatabase => return SeatStart::Refused,
            WakeUpDatabase::Open(core) => Arc::clone(core),
        };
        if !take_seat(in_flight, seats) {
            return SeatStart::Refused;
        }
        let key = WakeUpKey::of(&frame);
        let (signals, control) = mpsc::channel(WAKE_UP_CONTROL_SIGNALS);
        let _replaced = self.lock().insert(key, signals);
        let seat = WakeUpOnSeat {
            context: context.clone(),
            core,
            hosts: self.clone(),
            in_flight: Arc::clone(in_flight),
            dispatch,
            key,
        };
        drop(tokio::spawn(seat.run_or_panic(frame, control)));
        SeatStart::Started
    }

    /// Gives `signal` to the host of the wake-up of `workflow_run_id` at
    /// `claim_generation`; a wake-up that ended (its end and the frame
    /// crossed) ignores it.
    pub(super) fn route(
        &self,
        workflow_run_id: Uuid,
        claim_generation: i64,
        signal: WakeUpControlSignal,
    ) {
        let key = WakeUpKey::new(workflow_run_id, claim_generation);
        let sender = self.lock().get(&key).cloned();
        match sender {
            Some(signals) => give_signal(&signals, signal, key),
            None => tracing::debug!(
                workflow_run_id = %workflow_run_id,
                wake_up_generation = claim_generation,
                "a wake-up control frame names a wake-up that this child does not run; it is \
                 ignored"
            ),
        }
    }

    fn leave(&self, key: WakeUpKey) {
        let _removed = self.lock().remove(&key);
    }
}

/// One wake-up on a seat of a shared child.
struct WakeUpOnSeat {
    context: HostContext,
    core: Arc<ChildWakeUpCore>,
    hosts: SeatWakeUpHosts,
    in_flight: Arc<AtomicUsize>,
    dispatch: DispatchNumber,
    key: WakeUpKey,
}

impl WakeUpOnSeat {
    /// [`Self::run`]. A panic of it, outside the engine of the wake-up, ends the
    /// child as a panic of the engine does: the wake-up would have no end, and
    /// its seat would never be free again.
    async fn run_or_panic(self, frame: WakeUpFrame, control: mpsc::Receiver<WakeUpControlSignal>) {
        let core_stop = self.hosts.core_stop.clone();
        let (workflow_run_id, claim_generation) = (frame.workflow_run_id, frame.claim_generation);
        match CatchPanic::new(self.run(frame, control)).await {
            Ok(()) => {}
            Err(panic) => core_stop.note_engine_panic(WakeUpEnginePanic {
                workflow_run_id,
                claim_generation,
                cause: panic.text,
            }),
        }
    }

    /// Runs the wake-up `frame` with its control signals `control`, frees
    /// its seat, then queues its end frame. A body that did not stop is
    /// reported and frees no seat. A panic of its engine frees no seat and
    /// sends no frame: the child ends.
    async fn run(self, frame: WakeUpFrame, mut control: mpsc::Receiver<WakeUpControlSignal>) {
        let turn = run_wake_up_turn(
            &self.core,
            &self.context.body_hosting,
            &self.context.code,
            frame,
            self.hosts.seat_kind.seat(self.dispatch),
            &mut control,
        );
        tokio::pin!(turn);
        let end = tokio::select! {
            end = &mut turn => end,
            never = tell_commits(&self.core, &self.context.writer) => match never {},
        };
        self.hosts.leave(self.key);
        let frame = match end {
            TurnEnd::Report(frame) => {
                let _held_before = self.in_flight.fetch_sub(1, Ordering::AcqRel);
                frame
            }
            TurnEnd::Stuck(stuck) => ChildFrame::WakeUpStuck(stuck),
            TurnEnd::EnginePanicked(panic) => {
                self.hosts.core_stop.note_engine_panic(panic);
                return;
            }
        };
        self.core.send_notices(&self.context.writer).await;
        self.context.writer.send(frame).await;
    }
}
