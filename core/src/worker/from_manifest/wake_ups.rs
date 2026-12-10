//! The begun wake-ups of a worker that wait for a seat of their budget: the
//! hand-off between the claim loop and the dispatch of a wake-up to a child
//! seat.
//!
//! - The claim loop claims and begins wake-ups strictly into the free seats
//!   of a budget that no waiting wake-up holds (zero prefetch), and hands
//!   each begun wake-up here ([`AwaitingSeats::hand_off`]) with the budget
//!   whose seat runs it and the child it needs ([`WakeUpHandOff`]).
//! - A waiting wake-up holds one seat of its budget: the claim loop counts
//!   it against the free seats of both the wake-up claim and the task claim.
//! - The dispatch of a wake-up to a child seat (the wake-up run frames)
//!   takes the waiting wake-ups from here. A wake-up that no seat took by
//!   the graceful stop is released unhosted ([`release_waiting_at_stop`]):
//!   no child ever had it, so its run is due again at once for any worker.
//! - The waiting wake-ups of a budget never pass the wake-up seats of the
//!   profile's children of that budget ([`wake_up_seat_sizing`]); a hand-off
//!   past them is a defect of the claim loop and fails loud.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::{Mutex, PoisonError};

use uuid::Uuid;

use crate::core::config::worker_profile::WorkerProfile;
use crate::worker::claim_pass::PreparedBegunWakeUp;
use crate::worker::connection_fit::{wake_up_seat_sizing, ChildMode};
use crate::worker::executor::slots::{ChildOfRun, ExecutionClass};
use crate::worker::worker::{WorkerCoordinator, WorkerCoordinatorError};
use crate::workflow_engine::wake_up::WakeUpReleaseOutcome;

/// One wake-up that the worker claimed and began, handed to the seats of
/// its budget: what the dispatch to a child seat needs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct WakeUpHandOff {
    /// The begun wake-up: its run, its claim generation, its version.
    pub(crate) wake_up: PreparedBegunWakeUp,
    /// The budget whose seat runs it: the class of its route, or the
    /// isolated budget for a shared class that the worker runs no children
    /// of.
    pub(crate) budget: ExecutionClass,
    /// Any child of the budget, or a fresh isolated child when the wake-up
    /// probation asks that the wake-up run alone in a new process.
    pub(crate) child: ChildOfRun,
}

/// The wake-up seats of one worker, by budget: the most wake-ups that wait
/// in each.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct WakeUpSeats {
    isolated: u32,
    shared_async: u32,
    shared_thread: u32,
}

impl WakeUpSeats {
    /// The wake-up seats of the children of `profile`. Pure.
    fn of_profile(profile: &WorkerProfile) -> Self {
        let mut seats = Self {
            isolated: 0,
            shared_async: 0,
            shared_thread: 0,
        };
        for sizing in wake_up_seat_sizing(profile) {
            let total = sizing.total_wake_up_seats();
            match sizing.mode {
                ChildMode::Isolated => seats.isolated = total,
                ChildMode::SharedAsync => seats.shared_async = total,
                ChildMode::SharedThread => seats.shared_thread = total,
            }
        }
        seats
    }

    /// The wake-up seats of `budget`. Pure.
    const fn of(self, budget: ExecutionClass) -> u32 {
        match budget {
            ExecutionClass::Isolated => self.isolated,
            ExecutionClass::SharedAsync => self.shared_async,
            ExecutionClass::SharedThread => self.shared_thread,
        }
    }
}

/// The begun wake-ups that wait for a seat of their budget, oldest first.
#[derive(Debug)]
pub(crate) struct AwaitingSeats {
    seats: WakeUpSeats,
    waiting: Mutex<Vec<WakeUpHandOff>>,
}

impl AwaitingSeats {
    /// No waiting wake-up, bounded by the wake-up seats of `profile`.
    pub(crate) fn of_profile(profile: &WorkerProfile) -> Self {
        Self {
            seats: WakeUpSeats::of_profile(profile),
            waiting: Mutex::new(Vec::new()),
        }
    }

    /// The wake-ups that wait for a seat of `budget`.
    pub(crate) fn waiting_in(&self, budget: ExecutionClass) -> u32 {
        let waiting = self.lock();
        let count = waiting
            .iter()
            .filter(|hand_off| hand_off.budget == budget)
            .count();
        u32::try_from(count).unwrap_or(u32::MAX)
    }

    /// Keeps `hand_off` until a seat of its budget takes it, or until the
    /// stop.
    ///
    /// # Panics
    ///
    /// When the budget already holds as many waiting wake-ups as it has
    /// wake-up seats: the claim loop claims only into the seats that no
    /// waiting wake-up holds, so such a hand-off is a defect.
    pub(crate) fn hand_off(&self, hand_off: WakeUpHandOff) {
        let mut waiting = self.lock();
        let budget = hand_off.budget;
        let held = waiting.iter().filter(|held| held.budget == budget).count();
        let seats = self.seats.of(budget);
        assert!(
            u32::try_from(held).is_ok_and(|held| held < seats),
            "the begun wake-up of workflow run {} was handed to the {budget} budget, whose {seats} \
             wake-up seats already hold {held} waiting wake-ups",
            hand_off.wake_up.workflow_run_id,
        );
        waiting.push(hand_off);
    }

    /// Takes every waiting wake-up, oldest first.
    fn take_all(&self) -> Vec<WakeUpHandOff> {
        std::mem::take(&mut *self.lock())
    }

    /// The waiting wake-ups, oldest first, left in place.
    #[cfg(test)]
    pub(crate) fn waiting(&self) -> Vec<WakeUpHandOff> {
        self.lock().clone()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Vec<WakeUpHandOff>> {
        // A panic while the lock was held leaves a list of whole hand-offs.
        self.waiting.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// What the graceful stop did with the wake-ups that waited for a seat.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WakeUpsAtStop {
    /// The release applied: the entry left this worker's claim (back to
    /// waiting, or settled by the release statement).
    pub release_applied: usize,
    /// The release found the entry or its run no longer held by this claim
    /// (lost claim, entry or run absent, run ended): nothing was owed.
    pub not_held: usize,
    /// The release statement failed; the reaper releases the entry once a
    /// peer declares this worker dead.
    pub left_to_the_reaper: usize,
}

/// Releases unhosted every wake-up that still waits in `awaiting`, through
/// `coordinator`. Each failure is logged with the run and its cause.
///
/// # Panics
///
/// When the release statement answers `Defect` (a newer generation of the
/// run began, or another worker holds this generation): this worker began
/// the wake-up and no child had it, so the answer is a defect.
pub(crate) async fn release_waiting_at_stop(
    awaiting: &AwaitingSeats,
    coordinator: &WorkerCoordinator,
) -> WakeUpsAtStop {
    let mut report = WakeUpsAtStop::default();
    for hand_off in awaiting.take_all() {
        let run = hand_off.wake_up.workflow_run_id;
        match coordinator
            .release_unhosted_wake_up(&hand_off.wake_up)
            .await
        {
            Ok(outcome) => count_release(&mut report, run, outcome),
            Err(error) => {
                log_release_failure(run, &error);
                report.left_to_the_reaper += 1;
            }
        }
    }
    report
}

/// Counts the release `outcome` of the wake-up of run `run` into `report`.
fn count_release(report: &mut WakeUpsAtStop, run: Uuid, outcome: WakeUpReleaseOutcome) {
    match outcome {
        WakeUpReleaseOutcome::Released
        | WakeUpReleaseOutcome::Suspended
        | WakeUpReleaseOutcome::Quarantined => report.release_applied += 1,
        WakeUpReleaseOutcome::AlreadyEnded
        | WakeUpReleaseOutcome::LostClaim
        | WakeUpReleaseOutcome::WakeUpAbsent
        | WakeUpReleaseOutcome::RunAbsent => report.not_held += 1,
        WakeUpReleaseOutcome::Defect => panic!(
            "the unhosted release of the begun wake-up of workflow run {run} at the worker stop \
             answered Defect: a newer generation began or another worker holds this one, yet no \
             child had the wake-up"
        ),
    }
}

/// Logs a failed release of the wake-up of run `run` at the stop.
fn log_release_failure(run: Uuid, error: &WorkerCoordinatorError) {
    tracing::warn!(
        workflow_run_id = %run,
        %error,
        "the release of the begun wake-up of workflow run {run} at the worker stop failed \
         ({error}); the reaper releases it once the worker is declared dead"
    );
}
