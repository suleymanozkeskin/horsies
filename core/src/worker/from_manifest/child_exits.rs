//! The exits of children with seat occupants, on the served path: the
//! attempts and the wake-ups that the worker dispatched, kept until each
//! end is written ([`Dispatched`]), and the one settlement of each child
//! exit ([`WorkerCoordinator::settle_child_exit`]) for every occupant that
//! it ended.
//!
//! A pool answers each occupant of a child exit with its share of one
//! report ([`ChildExitShare`] for an attempt, [`WakeUpExitShare`] for a
//! wake-up). The first occupant whose task asks settles the exit for all of
//! them; the others read the same settlement. The outcome writer of the
//! slots writes only the ends that one attempt owns.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use perennial_core_model::core::task::ExecutionMode;
use std::collections::{HashMap, HashSet};
use std::sync::{Mutex, MutexGuard, PoisonError};

use uuid::Uuid;

use crate::worker::claim_pass::{PreparedBegunAttempt, PreparedBegunWakeUp};
use crate::worker::executor::slots::outcome::settlement_of;
use crate::worker::executor::slots::{
    ChildExitReport, ChildExitShare, ClaimedTask, ExitDecision, SettledChildExit, Settlement,
    WakeUpExitShare, WakeUpSettlement,
};
use crate::worker::probation::{ChildOccupantFacts, WakeUpOccupantFacts};
use crate::worker::worker::{ChildExitInput, ExitedOccupant, ExitedWakeUp, WorkerCoordinator};
use perennial_core_model::core::lifecycle::MAX_SUSPECT_COUNT;
use perennial_core_store::broker::contract_breach::ContractBreach;
use perennial_core_store::broker::worker_state::ClassCounts;

/// One dispatched attempt: its begun attempt and the task that its pool
/// took.
#[derive(Debug, Clone)]
pub(crate) struct DispatchedAttempt {
    pub(crate) attempt: PreparedBegunAttempt,
    pub(crate) task: ClaimedTask,
}

/// The attempts that the worker dispatched to its pools, by task run id,
/// from the dispatch until each end is written. Bounded by the attempts in
/// flight: at most the claim budget of the worker.
#[derive(Debug, Default)]
pub(crate) struct DispatchedAttempts(Mutex<HashMap<Uuid, DispatchedAttempt>>);

impl DispatchedAttempts {
    fn lock(&self) -> MutexGuard<'_, HashMap<Uuid, DispatchedAttempt>> {
        // A poisoned lock means a panic while it was held; the map is
        // still a valid value.
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Keeps `dispatched` until its end is written.
    ///
    /// # Panics
    ///
    /// When the task run is dispatched already: a task run has one live
    /// attempt, and the claim gives it to this worker once.
    pub(crate) fn keep(&self, dispatched: DispatchedAttempt) {
        let id = dispatched.attempt.task_run_id;
        if self.lock().insert(id, dispatched).is_some() {
            panic!("task run {id} was dispatched twice by this worker");
        }
    }

    /// Forgets the attempt of `task_run_id`, whose end settled as
    /// `settlement`: the worker holds its claim no more
    /// ([`HeldClaim::settled_as`]).
    ///
    /// [`HeldClaim::settled_as`]: crate::worker::held_claims::HeldClaim::settled_as
    pub(crate) fn forget(&self, task_run_id: Uuid, settlement: Settlement) {
        let forgotten = self.lock().remove(&task_run_id);
        if let Some(dispatched) = forgotten {
            dispatched.attempt.hold.settled_as(settlement);
        }
    }

    /// Whether the worker keeps the attempt of `task_run_id` now.
    #[cfg(any(test, feature = "test-support"))]
    pub(super) fn keeps(&self, task_run_id: Uuid) -> bool {
        self.lock().contains_key(&task_run_id)
    }

    /// The dispatched attempts by the class of their row. Reads under the
    /// lock of the map.
    pub(super) fn counts_by_class(&self) -> ClassCounts {
        self.lock()
            .values()
            .fold(ClassCounts::default(), |counts, dispatched| {
                counts.plus(dispatched.task.execution, 1)
            })
    }

    /// The occupants of `exit`, each with its dispatched attempt.
    ///
    /// # Panics
    ///
    /// When an occupant of the exit is not kept: an occupant is dispatched,
    /// and its attempt is kept until its own end, which waits for this
    /// settlement.
    fn occupants_of(&self, exit: &ChildExitReport) -> Vec<ExitedOccupant> {
        let kept = self.lock();
        exit.occupants
            .iter()
            .map(|occupant| {
                let Some(dispatched) = kept.get(&occupant.task_run_id) else {
                    panic!(
                        "task run {} is an occupant of an exited child and was not dispatched \
                         by this worker",
                        occupant.task_run_id
                    );
                };
                let attempt = &dispatched.attempt;
                ExitedOccupant {
                    facts: ChildOccupantFacts {
                        task_run_id: attempt.task_run_id,
                        task_name_id: attempt.task_name_id,
                        task_name: attempt.task_name.clone(),
                        attempt: attempt.attempt,
                        max_attempts: attempt.max_attempts,
                        current_suspect_count: suspect_count_or_most(
                            &format!("task run {}", attempt.task_run_id),
                            attempt.suspect_count,
                        ),
                        stuck: occupant.stuck,
                        is_stop_requested: occupant.is_stop_requested,
                        own_timeout_passed: occupant.own_timeout_passed,
                    },
                    attempt: attempt.clone(),
                    task: dispatched.task.clone(),
                }
            })
            .collect()
    }
}

/// The wake-ups that the worker dispatched to its pools, by workflow run,
/// from the dispatch until each end is settled, and the fresh-process
/// confirmations that it claimed and has not begun. Bounded by the wake-ups
/// in flight: at most the seats of the worker and the wake-ups that wait
/// for them.
#[derive(Debug, Default)]
pub(crate) struct DispatchedWakeUps(Mutex<HeldWakeUps>);

/// The wake-ups that the worker holds, by workflow run.
#[derive(Debug, Default)]
struct HeldWakeUps {
    /// The begun wake-ups, until each end is settled.
    begun: HashMap<Uuid, PreparedBegunWakeUp>,
    /// The claimed confirmations that wait for their fresh child, not
    /// begun.
    awaiting_begin: HashSet<Uuid>,
}

impl HeldWakeUps {
    fn holds(&self, run: Uuid) -> bool {
        self.begun.contains_key(&run) || self.awaiting_begin.contains(&run)
    }
}

impl DispatchedWakeUps {
    fn lock(&self) -> MutexGuard<'_, HeldWakeUps> {
        // A poisoned lock means a panic while it was held; the maps are
        // still valid values.
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Keeps `wake_up` until its end is settled.
    ///
    /// # Panics
    ///
    /// When a wake-up of its run is held already: a run has at most one
    /// wake-up at a time, its begin gave it to this worker, and the claim
    /// skips every run that this worker holds
    /// ([`ClaimWakeUpsRequest::runs_held_by_worker`]).
    ///
    /// [`ClaimWakeUpsRequest::runs_held_by_worker`]: perennial_core_store::broker::claims::ClaimWakeUpsRequest::runs_held_by_worker
    pub(crate) fn keep(&self, wake_up: PreparedBegunWakeUp) {
        let run = wake_up.workflow_run_id;
        let mut held = self.lock();
        if held.holds(run) {
            panic!("a second wake-up of workflow run {run} was dispatched by this worker");
        }
        let _absent = held.begun.insert(run, wake_up);
    }

    /// Holds the claimed confirmation of `run`, not begun, until it begins
    /// or is released.
    ///
    /// # Panics
    ///
    /// When a wake-up of the run is held already: its claim gave it to this
    /// worker alone.
    pub(super) fn hold_unbegun(&self, run: Uuid) {
        let mut held = self.lock();
        if held.holds(run) {
            panic!("the confirmation of workflow run {run} was claimed while this worker held it");
        }
        let _new = held.awaiting_begin.insert(run);
    }

    /// Keeps the confirmation `begun`, begun on its fresh child, in the
    /// place of its claim that waited for the begin.
    ///
    /// # Panics
    ///
    /// When its run did not wait for a begin: the begin follows the hold.
    pub(super) fn begun(&self, begun: PreparedBegunWakeUp) {
        let run = begun.workflow_run_id;
        let mut held = self.lock();
        if !held.awaiting_begin.remove(&run) {
            panic!(
                "the confirmation of workflow run {run} began, and this worker held no claim of it"
            );
        }
        let _absent = held.begun.insert(run, begun);
    }

    /// The wake-ups that the worker holds: begun, or claimed and waiting
    /// for their fresh child.
    pub(super) fn held_count(&self) -> usize {
        let held = self.lock();
        held.begun.len().saturating_add(held.awaiting_begin.len())
    }

    /// Whether the worker holds the run `workflow_run_id` now, begun or
    /// claimed and waiting for its fresh child.
    #[cfg(any(test, feature = "test-support"))]
    pub(super) fn holds_run(&self, workflow_run_id: Uuid) -> bool {
        self.lock().holds(workflow_run_id)
    }

    /// Forgets the wake-up of `workflow_run_id`: its end was settled, or
    /// its claim was released.
    pub(super) fn forget(&self, workflow_run_id: Uuid) {
        let mut held = self.lock();
        let _forgotten = held.begun.remove(&workflow_run_id);
        let _released = held.awaiting_begin.remove(&workflow_run_id);
    }

    /// Keeps `kept`, the wake-up begun again for its fresh confirmation, in
    /// the place of the wake-up of its run that it replaces, in one step:
    /// the run stays held by this worker from the loss to the end of its
    /// confirmation.
    ///
    /// # Panics
    ///
    /// When no wake-up of the run is kept: the replaced wake-up is kept
    /// until its end was settled, which begins `kept`.
    pub(super) fn replace_with_kept(&self, kept: PreparedBegunWakeUp) {
        let run = kept.workflow_run_id;
        if self.lock().begun.insert(run, kept).is_none() {
            panic!(
                "the wake-up of workflow run {run} was begun again for its fresh confirmation, \
                 and no wake-up of the run was kept"
            );
        }
    }

    /// The runs whose wake-ups this worker holds: dispatched to a seat or
    /// waiting for one, kept for a fresh confirmation, or claimed as a
    /// confirmation that waits for its fresh child. Bounded by the wake-ups
    /// in flight.
    pub(super) fn held_runs(&self) -> HashSet<Uuid> {
        let held = self.lock();
        held.begun
            .keys()
            .chain(held.awaiting_begin.iter())
            .copied()
            .collect()
    }

    /// The wake-ups of `exit`, each with its begun wake-up.
    ///
    /// # Panics
    ///
    /// When a wake-up of the exit is not kept: it is dispatched, and kept
    /// until its own end, which waits for this settlement.
    fn wake_ups_of(&self, exit: &ChildExitReport) -> Vec<ExitedWakeUp> {
        let held = self.lock();
        exit.wake_ups
            .iter()
            .map(|occupant| {
                let Some(wake_up) = held.begun.get(&occupant.workflow_run_id) else {
                    panic!(
                        "workflow run {} has a wake-up on an exited child that this worker did \
                         not dispatch",
                        occupant.workflow_run_id
                    );
                };
                ExitedWakeUp {
                    facts: WakeUpOccupantFacts {
                        workflow_run_id: wake_up.workflow_run_id,
                        workflow_version_id: wake_up.workflow_version_id,
                        workflow_name: wake_up.workflow_name.clone(),
                        current_suspect_count: suspect_count_or_most(
                            &format!("the wake-up of workflow run {}", wake_up.workflow_run_id),
                            wake_up.wake_up_suspect_count,
                        ),
                        current_placement: wake_up.wake_up_placement,
                        stuck: occupant.stuck,
                        own_time_limit_passed: occupant.own_time_limit_passed,
                    },
                    wake_up: wake_up.clone(),
                }
            })
            .collect()
    }
}

/// The attempts and the wake-ups that the worker dispatched, until each
/// end is written: the facts of the occupants of a child exit.
#[derive(Debug, Default)]
pub(crate) struct Dispatched {
    pub(crate) attempts: DispatchedAttempts,
    pub(crate) wake_ups: DispatchedWakeUps,
}

/// The suspect count `stored` of `run` as the probation reads it. Pure.
///
/// Errors: a count outside 0 to 2, which the CHECK of its row does not allow.
fn suspect_count_of(run: &str, stored: i16) -> Result<u8, ContractBreach> {
    u8::try_from(stored)
        .ok()
        .filter(|count| *count <= MAX_SUSPECT_COUNT)
        .ok_or_else(|| ContractBreach::outside_its_set(run, "suspect count", stored))
}

/// The suspect count `stored` of `run`, an occupant of a child that exited. A
/// count that breaks its contract is logged and counts as the highest one: the
/// run goes on alone in an isolated child, and the exit settles for the other
/// occupants.
fn suspect_count_or_most(run: &str, stored: i16) -> u8 {
    suspect_count_of(run, stored).unwrap_or_else(|breach| {
        tracing::error!(
            cause = %breach,
            "an occupant of an exited child has a broken suspect count ({breach}); it goes on \
             alone in an isolated child",
        );
        MAX_SUSPECT_COUNT
    })
}

/// The settlement of the occupant of `share`: the exit of its child is
/// settled once for every occupant ([`WorkerCoordinator::settle_child_exit`]);
/// this occupant reads its own end from it.
///
/// # Panics
///
/// When the settlement has no end for the occupant: the settlement writes
/// one end for each occupant of the exit.
pub(crate) async fn settle_exit_share(
    coordinator: &WorkerCoordinator,
    dispatched: &Dispatched,
    share: &ChildExitShare,
) -> (Settlement, ExitDecision) {
    let exit = share.exit();
    let settled = exit
        .settle_once(|| settle_exit(coordinator, dispatched, exit))
        .await;
    match (
        settled.ends.get(&share.task_run_id()),
        settled.decisions.get(&share.task_run_id()),
    ) {
        (Some(settlement), Some(decision)) => (*settlement, *decision),
        (Some(_) | None, None) | (None, Some(_)) => panic!(
            "the settlement of a child exit has no end or no decision for its occupant {}",
            share.task_run_id()
        ),
    }
}

/// The settlement of the wake-up of `share`: the exit of its child is
/// settled once for every occupant ([`WorkerCoordinator::settle_child_exit`]);
/// this wake-up reads its own end from it.
///
/// # Panics
///
/// When the settlement has no end for the wake-up: the settlement writes
/// one end for each wake-up of the exit.
pub(crate) async fn settle_wake_up_exit_share(
    coordinator: &WorkerCoordinator,
    dispatched: &Dispatched,
    share: &WakeUpExitShare,
) -> WakeUpSettlement {
    let exit = share.exit();
    let settled = exit
        .settle_once(|| settle_exit(coordinator, dispatched, exit))
        .await;
    match settled.wake_up_ends.get(&share.workflow_run_id()) {
        Some(settlement) => *settlement,
        None => panic!(
            "the settlement of a child exit has no end for its wake-up of workflow run {}",
            share.workflow_run_id()
        ),
    }
}

/// Settles `exit` for every occupant and reads each end write as a
/// settlement.
async fn settle_exit(
    coordinator: &WorkerCoordinator,
    dispatched: &Dispatched,
    exit: &ChildExitReport,
) -> SettledChildExit {
    let occupants = dispatched.attempts.occupants_of(exit);
    let wake_ups = dispatched.wake_ups.wake_ups_of(exit);
    let settlement = coordinator
        .settle_child_exit(&ChildExitInput {
            execution_mode: exit.execution_mode,
            occupants_done: exit.occupants_done,
            trigger: exit.trigger,
            occupants: &occupants,
            wake_ups: &wake_ups,
            loss: exit.loss.as_str(),
            blocked_loop: exit.blocked_loop.as_ref(),
        })
        .await;
    let tasks: HashMap<Uuid, &ClaimedTask> = occupants
        .iter()
        .map(|occupant| (occupant.task.task_id, &occupant.task))
        .collect();
    let ends = settlement
        .outcomes
        .into_iter()
        .map(|(task_run_id, written)| match tasks.get(&task_run_id) {
            Some(task) => (task_run_id, settlement_of(task, written, false)),
            None => panic!(
                "the settlement of a child exit wrote an end for {task_run_id}, which no \
                 occupant of the exit is"
            ),
        })
        .collect();
    SettledChildExit {
        ends,
        decisions: settlement.decisions.into_iter().collect(),
        wake_up_ends: settlement.wake_up_outcomes.into_iter().collect(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use perennial_core_store::test_support::LogCapture;

    #[test]
    fn a_suspect_count_from_zero_to_two_is_read_as_stored() {
        for stored in 0..=2_i16 {
            let count = suspect_count_of("task run 7", stored).expect("a count of the CHECK");
            assert_eq!(i16::from(count), stored);
        }
    }

    /// The exit settles for the other occupants of the child, so this read never
    /// panics.
    #[test]
    fn a_suspect_count_outside_its_check_is_logged_and_counts_as_the_highest_one() {
        for stored in [-1_i16, 3, i16::MAX] {
            let capture = LogCapture::new();
            let count = {
                let _guard = capture.set_default();
                suspect_count_or_most("task run 7", stored)
            };
            assert_eq!(count, MAX_SUSPECT_COUNT, "{stored}");
            let text = format!("task run 7 has the suspect count {stored}, outside its CHECK");
            assert!(
                capture
                    .lines_starting(tracing::Level::ERROR, "an occupant of an exited child")
                    .iter()
                    .any(|line| line.message.contains(&text)),
                "{text}"
            );
        }
    }
}
