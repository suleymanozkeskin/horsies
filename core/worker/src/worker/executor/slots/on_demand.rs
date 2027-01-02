//! The seat of the isolated child that a worker starts on demand.
//!
//! Work can need a child process of its own (a run whose wake-up killed its
//! child, a task whose attempt did) on a worker whose profile has shared
//! children only. Such a worker has one slot more, with no process: the claim
//! loop looks at the isolated routes, and while work waits there, one isolated
//! child runs it. A worker with isolated children has no such slot.
//!
//! The child takes the place of one shared seat, so a worker never executes
//! more runs at once than its profile has seats:
//! - work waits: one freed shared seat is kept for the child, and the child
//!   starts when a seat is free ([`OnDemandSeat::start_in_place_of_a_seat`]);
//! - the seat is kept while the child starts, until a claim step offered the
//!   child to the isolated routes, and while the child holds an occupant;
//! - an idle child after that keeps no seat, and takes work only when a shared
//!   seat is free. The isolated routes are claimed first, so the next free seat
//!   goes to waiting isolated work;
//! - no work waits: the idle child ends, and the slot has no process.
//!
//! A slot that is down after a failed boot keeps no seat: a child that cannot
//! start takes nothing from the shared work.

use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use tokio::sync::Notify;
use tokio::time::Instant;

use super::budgets::FreeCapacity;

/// What the slot of the on-demand child is for now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Demand {
    /// No work waits: the slot has no process, or its idle child is to end.
    NoWork,
    /// Work waits, and no shared seat was free since: the next one is kept.
    WaitsForSeat,
    /// The child is to start in the place of a shared seat, or it started and
    /// no claim step offered it to the isolated routes yet.
    Starting,
    /// A claim step offered the child to the isolated routes.
    Offered,
}

/// The state of the child of the slot, as the free capacity reads it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OnDemandChild {
    /// The slot holds or queues an occupant, or a lost child of it can still
    /// run one.
    Occupied,
    /// The child is ready and holds no occupant.
    Idle,
    /// No child is ready: the slot has no process, or its child starts.
    NotReady,
    /// The boot of the child failed, and the slot waits before the next one.
    Down,
}

/// Whether a look at the isolated routes is due.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RouteLook {
    Due,
    NotBefore(Instant),
}

/// Whether work that waits on an isolated route is news.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WaitingWork {
    /// No work waited at the last look.
    New,
    Known,
}

/// What the slot does while it has no child.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SlotWithoutChild {
    BootsAChild,
    StaysEmpty,
}

struct SeatState {
    demand: Demand,
    next_look: Option<Instant>,
}

/// The seat of the on-demand child: the claim loop writes the demand, the slot
/// task and the free capacity read it.
pub struct OnDemandSeat {
    state: Mutex<SeatState>,
    /// Wakes the slot task: the child is to start, or to end.
    changed: Notify,
}

impl Default for OnDemandSeat {
    fn default() -> Self {
        Self {
            state: Mutex::new(SeatState {
                demand: Demand::NoWork,
                next_look: None,
            }),
            changed: Notify::new(),
        }
    }
}

impl OnDemandSeat {
    fn lock(&self) -> MutexGuard<'_, SeatState> {
        // A poisoned lock means a panic while it was held; the state is one
        // valid value at each step.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether the claim loop looks at the isolated routes at `now`. A look
    /// that is due sets the next one, `interval` later.
    pub fn look_at(&self, now: Instant, interval: Duration) -> RouteLook {
        let mut state = self.lock();
        match state.next_look {
            Some(next) if next > now => RouteLook::NotBefore(next),
            Some(_) | None => {
                state.next_look = Some(now + interval);
                RouteLook::Due
            }
        }
    }

    /// Makes the next look due at once: this worker moved an attempt to an
    /// isolated route itself, so work waits there and no look has to find it.
    pub fn look_at_the_next_step(&self) {
        self.lock().next_look = None;
    }

    /// A look found work on an isolated route.
    pub fn work_waits(&self) -> WaitingWork {
        let mut state = self.lock();
        match state.demand {
            Demand::NoWork => {
                state.demand = Demand::WaitsForSeat;
                WaitingWork::New
            }
            Demand::WaitsForSeat | Demand::Starting | Demand::Offered => WaitingWork::Known,
        }
    }

    /// A look found no work on an isolated route: no seat is kept, and the
    /// child `child` ends when it is idle. A child that starts is offered
    /// first, and an occupied one goes on.
    pub fn no_work_waits(&self, child: OnDemandChild) {
        let mut state = self.lock();
        match (state.demand, child) {
            (Demand::WaitsForSeat, _)
            | (Demand::Offered, OnDemandChild::Idle | OnDemandChild::NotReady) => {
                state.demand = Demand::NoWork;
                self.changed.notify_one();
            }
            (Demand::Offered, OnDemandChild::Occupied | OnDemandChild::Down)
            | (Demand::NoWork | Demand::Starting, _) => {}
        }
    }

    /// Starts the child when work waits for a seat and `free`, the free seats
    /// of the shared pools, has one.
    pub fn start_in_place_of_a_seat(&self, free: FreeCapacity) {
        let mut state = self.lock();
        match (state.demand, free.shared_seats()) {
            (Demand::WaitsForSeat, 1..) => {
                state.demand = Demand::Starting;
                self.changed.notify_one();
            }
            (Demand::WaitsForSeat, 0)
            | (Demand::NoWork | Demand::Starting | Demand::Offered, _) => {}
        }
    }

    /// A claim step offered the ready child to every isolated route.
    pub fn offered(&self) {
        let mut state = self.lock();
        match state.demand {
            Demand::Starting => state.demand = Demand::Offered,
            Demand::NoWork | Demand::WaitsForSeat | Demand::Offered => {}
        }
    }

    /// Whether work waits for a shared seat to get free.
    pub fn waits_for_seat(&self) -> bool {
        self.lock().demand == Demand::WaitsForSeat
    }

    /// The free capacity of the worker, from `free`, the free seats of its
    /// pools, and `child`, the state of the on-demand child.
    pub fn capacity(&self, free: FreeCapacity, child: OnDemandChild) -> FreeCapacity {
        let demand = self.lock().demand;
        let isolated = |isolated: u32, free: FreeCapacity| FreeCapacity { isolated, ..free };
        match (demand, child) {
            (_, OnDemandChild::Occupied) => isolated(0, free.less_one_shared_seat()),
            (Demand::Starting, OnDemandChild::Idle) => isolated(1, free.less_one_shared_seat()),
            (Demand::Starting, OnDemandChild::NotReady) | (Demand::WaitsForSeat, _) => {
                isolated(0, free.less_one_shared_seat())
            }
            (Demand::Offered, OnDemandChild::Idle) => isolated(free.shared_seats().min(1), free),
            (Demand::Starting | Demand::Offered, OnDemandChild::Down)
            | (Demand::Offered, OnDemandChild::NotReady)
            | (Demand::NoWork, _) => isolated(0, free),
        }
    }

    /// What the slot does with no child, while `waiting` occupants wait in its
    /// queue. An offered child that ended is not replaced until work waits
    /// again, but an occupant that was queued always gets a child. The end of an
    /// offered child makes the next look due at once: the child ended after a run,
    /// and more work can wait. Without it a worker would run one attempt that needs
    /// a fresh child in each poll interval.
    pub(super) fn slot_without_child(&self, waiting: usize) -> SlotWithoutChild {
        let mut state = self.lock();
        match (state.demand, waiting) {
            (Demand::Starting, _) => SlotWithoutChild::BootsAChild,
            (Demand::NoWork | Demand::WaitsForSeat | Demand::Offered, 1..) => {
                state.demand = Demand::Offered;
                SlotWithoutChild::BootsAChild
            }
            (Demand::Offered, 0) => {
                state.demand = Demand::NoWork;
                state.next_look = None;
                SlotWithoutChild::StaysEmpty
            }
            (Demand::NoWork | Demand::WaitsForSeat, 0) => SlotWithoutChild::StaysEmpty,
        }
    }

    /// Whether the idle child of the slot is to end.
    pub(super) fn idle_child_ends(&self) -> bool {
        match self.lock().demand {
            Demand::NoWork => true,
            Demand::WaitsForSeat | Demand::Starting | Demand::Offered => false,
        }
    }

    /// Waits for a change that the slot task reads. A change noted before the
    /// wait returns at once.
    pub async fn changed(&self) {
        self.changed.notified().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LOOK_EVERY: Duration = Duration::from_secs(5);

    fn free(shared_async: u32, shared_thread: u32) -> FreeCapacity {
        FreeCapacity {
            isolated: 0,
            shared_async,
            shared_thread,
        }
    }

    fn with_isolated(isolated: u32, free: FreeCapacity) -> FreeCapacity {
        FreeCapacity { isolated, ..free }
    }

    #[test]
    fn the_child_takes_the_place_of_one_seat_until_a_claim_step_offered_it() {
        let seat = OnDemandSeat::default();
        assert_eq!(
            seat.capacity(free(2, 1), OnDemandChild::NotReady),
            free(2, 1)
        );

        assert_eq!(seat.work_waits(), WaitingWork::New);
        assert_eq!(seat.work_waits(), WaitingWork::Known);
        seat.start_in_place_of_a_seat(free(0, 0));
        assert!(seat.waits_for_seat(), "no seat is free");
        assert_eq!(
            seat.capacity(free(1, 0), OnDemandChild::NotReady),
            free(0, 0),
            "the freed seat is kept"
        );
        assert_eq!(seat.slot_without_child(0), SlotWithoutChild::StaysEmpty);

        seat.start_in_place_of_a_seat(free(2, 1));
        assert_eq!(seat.slot_without_child(0), SlotWithoutChild::BootsAChild);
        assert_eq!(
            seat.capacity(free(2, 1), OnDemandChild::NotReady),
            free(1, 1)
        );
        assert_eq!(
            seat.capacity(free(2, 1), OnDemandChild::Idle),
            with_isolated(1, free(1, 1))
        );
    }

    #[test]
    fn an_offered_child_takes_work_only_with_a_free_seat_and_holds_one_while_it_runs() {
        let seat = OnDemandSeat::default();
        let _new = seat.work_waits();
        seat.start_in_place_of_a_seat(free(1, 0));
        seat.offered();

        assert_eq!(
            seat.capacity(free(1, 0), OnDemandChild::Idle),
            with_isolated(1, free(1, 0))
        );
        assert_eq!(seat.capacity(free(0, 0), OnDemandChild::Idle), free(0, 0));
        assert_eq!(
            seat.capacity(free(1, 0), OnDemandChild::Occupied),
            free(0, 0)
        );
    }

    #[test]
    fn a_child_that_cannot_start_keeps_no_seat() {
        let seat = OnDemandSeat::default();
        let _new = seat.work_waits();
        seat.start_in_place_of_a_seat(free(1, 0));

        assert_eq!(seat.capacity(free(1, 0), OnDemandChild::Down), free(1, 0));
    }

    #[test]
    fn the_idle_child_ends_when_a_look_finds_no_work_and_an_occupied_one_goes_on() {
        let seat = OnDemandSeat::default();
        let _new = seat.work_waits();
        seat.start_in_place_of_a_seat(free(1, 0));
        seat.no_work_waits(OnDemandChild::NotReady);
        assert!(
            !seat.idle_child_ends(),
            "a child that starts is offered first"
        );
        seat.offered();

        seat.no_work_waits(OnDemandChild::Occupied);
        assert!(!seat.idle_child_ends());
        seat.no_work_waits(OnDemandChild::Idle);
        assert!(seat.idle_child_ends());
        assert_eq!(seat.slot_without_child(0), SlotWithoutChild::StaysEmpty);
        assert_eq!(seat.work_waits(), WaitingWork::New);
    }

    #[test]
    fn a_child_that_ended_is_replaced_only_for_an_occupant_that_waits() {
        let seat = OnDemandSeat::default();
        let _new = seat.work_waits();
        seat.start_in_place_of_a_seat(free(1, 0));
        seat.offered();

        assert_eq!(seat.slot_without_child(1), SlotWithoutChild::BootsAChild);
        assert_eq!(seat.slot_without_child(0), SlotWithoutChild::StaysEmpty);
        assert!(seat.idle_child_ends());
    }

    #[test]
    fn a_look_is_due_once_in_each_interval() {
        let seat = OnDemandSeat::default();
        let start = Instant::now();

        assert_eq!(seat.look_at(start, LOOK_EVERY), RouteLook::Due);
        assert_eq!(
            seat.look_at(start + Duration::from_secs(1), LOOK_EVERY),
            RouteLook::NotBefore(start + LOOK_EVERY)
        );
        assert_eq!(seat.look_at(start + LOOK_EVERY, LOOK_EVERY), RouteLook::Due);
    }

    #[test]
    fn a_look_is_due_at_once_after_a_move_and_after_the_end_of_an_offered_child() {
        let seat = OnDemandSeat::default();
        let start = Instant::now();
        assert_eq!(seat.look_at(start, LOOK_EVERY), RouteLook::Due);

        seat.look_at_the_next_step();
        assert_eq!(seat.look_at(start, LOOK_EVERY), RouteLook::Due);

        let _new = seat.work_waits();
        seat.start_in_place_of_a_seat(free(1, 0));
        seat.offered();
        assert_eq!(seat.slot_without_child(0), SlotWithoutChild::StaysEmpty);
        assert_eq!(seat.look_at(start, LOOK_EVERY), RouteLook::Due);
    }
}
