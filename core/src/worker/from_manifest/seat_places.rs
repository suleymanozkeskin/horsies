//! The free places of the children, and who begins a run into each.
//!
//! Two owners begin runs into free places at once: the claim loop, and the seat
//! filler, which begins the attempts that the worker claimed ahead
//! ([`super::seat_filler`]). A pool counts a place as taken only when a run
//! reaches it, after its begin. So each owner first holds the places that it
//! begins into ([`PlacesHeld`]), under one lock: no place is given twice, and no
//! run is begun that finds no place.
//!
//! A due wake-up of a workflow run is never claimed ahead, so it cannot wait in
//! the buffer beside the attempts there. While one can wait for a place of a mode
//! ([`WakeUpsWait::MaybeDue`]), the filler leaves the places of that mode to the
//! claim loop, which claims wake-ups before it begins an attempt of the buffer.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use crate::worker::executor::slots::FreeCapacity;
use perennial_core_model::core::task::execution::ExecutionMode;

/// No place of any mode.
const NO_PLACE: FreeCapacity = FreeCapacity {
    isolated: 0,
    shared_async: 0,
    shared_thread: 0,
};

/// Whether a due wake-up of a workflow run can wait for a place of a mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum WakeUpsWait {
    NoneDue,
    MaybeDue,
}

/// The places that begins hold now, and the modes with a wake-up that can wait.
#[derive(Debug)]
struct State {
    held: FreeCapacity,
    wake_ups_wait: BTreeSet<ExecutionMode>,
}

/// The places of the children of one worker, as its two owners of begins share
/// them.
#[derive(Debug)]
pub(super) struct SeatPlaces(Mutex<State>);

impl Default for SeatPlaces {
    fn default() -> Self {
        Self(Mutex::new(State {
            held: NO_PLACE,
            wake_ups_wait: BTreeSet::new(),
        }))
    }
}

impl SeatPlaces {
    fn lock(&self) -> MutexGuard<'_, State> {
        // A poisoned lock means a panic while the state was held; its counts are
        // still valid values, so they are used as they are.
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Holds every place that `free` gives and that no begin holds. `free` reads
    /// the pools; it runs under the lock of the places. Never waits.
    pub(super) fn hold_all(self: &Arc<Self>, free: impl FnOnce() -> FreeCapacity) -> PlacesHeld {
        let mut state = self.lock();
        let open = less(free(), state.held);
        state.held = plus(state.held, open);
        PlacesHeld {
            places: Arc::clone(self),
            left: open,
        }
    }

    /// Holds the places that `take` uses of those that `free` gives, that no begin
    /// holds, and that no wake-up can wait for. `take` gets these and gives what
    /// it took and the places it needs. Never waits.
    pub(super) fn hold_for_attempts<T>(
        self: &Arc<Self>,
        free: impl FnOnce() -> FreeCapacity,
        take: impl FnOnce(FreeCapacity) -> (T, FreeCapacity),
    ) -> (T, PlacesHeld) {
        let mut state = self.lock();
        let mut open = less(free(), state.held);
        for &mode in &state.wake_ups_wait {
            open = open.less(mode, usize::MAX);
        }
        let (taken, used) = take(open);
        state.held = plus(state.held, used);
        let held = PlacesHeld {
            places: Arc::clone(self),
            left: used,
        };
        (taken, held)
    }

    /// Notes whether a due wake-up can wait for a place of `mode`.
    pub(super) fn note_wake_ups(&self, mode: ExecutionMode, wait: WakeUpsWait) {
        let mut state = self.lock();
        let _changed: bool = match wait {
            WakeUpsWait::MaybeDue => state.wake_ups_wait.insert(mode),
            WakeUpsWait::NoneDue => state.wake_ups_wait.remove(&mode),
        };
    }
}

/// Places that one owner begins runs into. Dropping it gives the rest back.
#[derive(Debug)]
#[must_use = "dropping the held places gives them back at once"]
pub(super) struct PlacesHeld {
    places: Arc<SeatPlaces>,
    left: FreeCapacity,
}

impl PlacesHeld {
    /// The places that are still held.
    pub(super) fn left(&self) -> FreeCapacity {
        self.left
    }

    /// A part of these places, `wanted` or as many as are held, on its own: the
    /// rest stays here.
    pub(super) fn split_off(&mut self, wanted: FreeCapacity) -> PlacesHeld {
        let part = at_most(self.left, wanted);
        self.left = less(self.left, part);
        PlacesHeld {
            places: Arc::clone(&self.places),
            left: part,
        }
    }

    /// Holds no more than `left` from now on. The owner calls it once a run
    /// reached its pool, which counts the place from then on.
    pub(super) fn keep_at_most(&mut self, left: FreeCapacity) {
        let kept = at_most(self.left, left);
        let mut state = self.places.lock();
        state.held = less(state.held, less(self.left, kept));
        self.left = kept;
    }
}

impl Drop for PlacesHeld {
    fn drop(&mut self) {
        self.keep_at_most(NO_PLACE);
    }
}

/// The places of `held`, and of each mode at most the ones of `bound`. Pure.
fn at_most(held: FreeCapacity, bound: FreeCapacity) -> FreeCapacity {
    FreeCapacity {
        isolated: held.isolated.min(bound.isolated),
        shared_async: held.shared_async.min(bound.shared_async),
        shared_thread: held.shared_thread.min(bound.shared_thread),
    }
}

/// `from` without the places of `taken`, none below 0. Pure.
fn less(from: FreeCapacity, taken: FreeCapacity) -> FreeCapacity {
    FreeCapacity {
        isolated: from.isolated.saturating_sub(taken.isolated),
        shared_async: from.shared_async.saturating_sub(taken.shared_async),
        shared_thread: from.shared_thread.saturating_sub(taken.shared_thread),
    }
}

/// The places of `one` and `other` together. Pure.
fn plus(one: FreeCapacity, other: FreeCapacity) -> FreeCapacity {
    FreeCapacity {
        isolated: one.isolated.saturating_add(other.isolated),
        shared_async: one.shared_async.saturating_add(other.shared_async),
        shared_thread: one.shared_thread.saturating_add(other.shared_thread),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn isolated(count: u32) -> FreeCapacity {
        FreeCapacity {
            isolated: count,
            ..NO_PLACE
        }
    }

    /// The places that the filler gets when it wants up to `wanted` isolated ones
    /// and the pools have `free`.
    fn filler_takes(places: &Arc<SeatPlaces>, free: u32, wanted: u32) -> (u32, PlacesHeld) {
        places.hold_for_attempts(
            || isolated(free),
            |open| {
                let used = open.isolated.min(wanted);
                (used, isolated(used))
            },
        )
    }

    #[test]
    fn a_place_that_one_owner_holds_is_free_for_no_other() {
        let places = Arc::new(SeatPlaces::default());
        let (taken, filler) = filler_takes(&places, 3, 1);
        assert_eq!(taken, 1);
        let claim_loop = places.hold_all(|| isolated(3));
        assert_eq!(claim_loop.left(), isolated(2));
        assert_eq!(filler_takes(&places, 3, 1).0, 0, "every place is held");
        drop(claim_loop);
        assert_eq!(places.hold_all(|| isolated(3)).left(), isolated(2));
        drop(filler);
        assert_eq!(places.hold_all(|| isolated(3)).left(), isolated(3));
    }

    /// A run that reached its pool is counted there, so its place is held no more.
    #[test]
    fn a_place_goes_back_when_its_run_reached_the_pool() {
        let places = Arc::new(SeatPlaces::default());
        let mut held = places.hold_all(|| isolated(2));
        held.keep_at_most(isolated(1));
        assert_eq!(held.left(), isolated(1));
        // One place is taken in the pool, one is held, and a third was freed.
        assert_eq!(filler_takes(&places, 2, 5).0, 1);
        held.keep_at_most(isolated(4));
        assert_eq!(
            held.left(),
            isolated(1),
            "an owner never gets more this way"
        );
    }

    /// A part that goes to a begin of its own is held until that begin ends.
    #[test]
    fn a_part_of_the_places_is_held_on_its_own() {
        let places = Arc::new(SeatPlaces::default());
        let mut held = places.hold_all(|| isolated(1));
        let part = held.split_off(isolated(3));
        assert_eq!((held.left(), part.left()), (NO_PLACE, isolated(1)));
        drop(held);
        assert_eq!(filler_takes(&places, 1, 1).0, 0, "the part is still held");
        drop(part);
        assert_eq!(filler_takes(&places, 1, 1).0, 1);
    }

    #[test]
    fn the_filler_leaves_the_places_of_a_mode_to_a_wake_up_that_can_wait() {
        let places = Arc::new(SeatPlaces::default());
        places.note_wake_ups(ExecutionMode::Isolated, WakeUpsWait::MaybeDue);
        assert_eq!(filler_takes(&places, 2, 2).0, 0);
        assert_eq!(places.hold_all(|| isolated(2)).left(), isolated(2));
        places.note_wake_ups(ExecutionMode::SharedAsync, WakeUpsWait::MaybeDue);
        places.note_wake_ups(ExecutionMode::Isolated, WakeUpsWait::NoneDue);
        assert_eq!(filler_takes(&places, 2, 2).0, 2);
    }
}
