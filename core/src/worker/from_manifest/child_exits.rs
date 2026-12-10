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

use std::collections::HashMap;
use std::sync::{Mutex, MutexGuard, PoisonError};

use uuid::Uuid;

use crate::worker::claim_pass::{PreparedBegunAttempt, PreparedBegunWakeUp};
use crate::worker::executor::slots::outcome::settlement_of;
use crate::worker::executor::slots::{
    ChildExitReport, ChildExitShare, ClaimedTask, SettledChildExit, Settlement, WakeUpExitShare,
    WakeUpSettlement,
};
use crate::worker::probation::{ChildOccupantFacts, WakeUpOccupantFacts};
use crate::worker::worker::{ChildExitInput, ExitedOccupant, ExitedWakeUp, WorkerCoordinator};

/// One dispatched attempt: its begun attempt and the task that its pool
/// took.
#[derive(Debug, Clone)]
pub(super) struct DispatchedAttempt {
    pub(super) attempt: PreparedBegunAttempt,
    pub(super) task: ClaimedTask,
}

/// The attempts that the worker dispatched to its pools, by task run id,
/// from the dispatch until each end is written. Bounded by the attempts in
/// flight: at most the claim budget of the worker.
#[derive(Debug, Default)]
pub(super) struct DispatchedAttempts(Mutex<HashMap<Uuid, DispatchedAttempt>>);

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
    pub(super) fn keep(&self, dispatched: DispatchedAttempt) {
        let id = dispatched.attempt.task_run_id;
        if self.lock().insert(id, dispatched).is_some() {
            panic!("task run {id} was dispatched twice by this worker");
        }
    }

    /// Forgets the attempt of `task_run_id`: its end was written.
    pub(super) fn forget(&self, task_run_id: Uuid) {
        let _forgotten = self.lock().remove(&task_run_id);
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
                        current_suspect_count: suspect_count_of(attempt),
                        is_stuck: occupant.is_stuck,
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
/// from the dispatch until each end is settled. Bounded by the wake-ups in
/// flight: at most the isolated seats of the worker and the wake-ups that
/// wait for them.
#[derive(Debug, Default)]
pub(super) struct DispatchedWakeUps(Mutex<HashMap<Uuid, PreparedBegunWakeUp>>);

impl DispatchedWakeUps {
    fn lock(&self) -> MutexGuard<'_, HashMap<Uuid, PreparedBegunWakeUp>> {
        // A poisoned lock means a panic while it was held; the map is
        // still a valid value.
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Keeps `wake_up` until its end is settled.
    ///
    /// # Panics
    ///
    /// When a wake-up of its run is dispatched already: a run has at most
    /// one wake-up at a time, and its begin gave it to this worker.
    pub(super) fn keep(&self, wake_up: PreparedBegunWakeUp) {
        let run = wake_up.workflow_run_id;
        if self.lock().insert(run, wake_up).is_some() {
            panic!("a second wake-up of workflow run {run} was dispatched by this worker");
        }
    }

    /// Forgets the wake-up of `workflow_run_id`: its end was settled.
    pub(super) fn forget(&self, workflow_run_id: Uuid) {
        let _forgotten = self.lock().remove(&workflow_run_id);
    }

    /// The wake-ups of `exit`, each with its begun wake-up.
    ///
    /// # Panics
    ///
    /// When a wake-up of the exit is not kept: it is dispatched, and kept
    /// until its own end, which waits for this settlement.
    fn wake_ups_of(&self, exit: &ChildExitReport) -> Vec<ExitedWakeUp> {
        let kept = self.lock();
        exit.wake_ups
            .iter()
            .map(|occupant| {
                let Some(wake_up) = kept.get(&occupant.workflow_run_id) else {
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
                        current_suspect_count: wake_up_suspect_count_of(wake_up),
                        current_placement: wake_up.wake_up_placement,
                        is_stuck: occupant.is_stuck,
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
pub(super) struct Dispatched {
    pub(super) attempts: DispatchedAttempts,
    pub(super) wake_ups: DispatchedWakeUps,
}

/// The wake-up suspect count of a begun wake-up, as the probation reads it.
///
/// # Panics
///
/// When the count is outside 0 to 2: the workflow run row holds it there
/// by its CHECK.
fn wake_up_suspect_count_of(wake_up: &PreparedBegunWakeUp) -> u8 {
    match u8::try_from(wake_up.wake_up_suspect_count) {
        Ok(count) if count <= crate::core::lifecycle::MAX_SUSPECT_COUNT => count,
        Ok(_) | Err(_) => panic!(
            "workflow run {} has the wake-up suspect count {}, outside 0 to 2",
            wake_up.workflow_run_id, wake_up.wake_up_suspect_count
        ),
    }
}

/// The suspect count of a claimed attempt, as the probation reads it.
///
/// # Panics
///
/// When the count is outside 0 to 2: the attempt queue holds it there by
/// its CHECK.
fn suspect_count_of(attempt: &PreparedBegunAttempt) -> u8 {
    match u8::try_from(attempt.suspect_count) {
        Ok(count) if count <= crate::core::lifecycle::MAX_SUSPECT_COUNT => count,
        Ok(_) | Err(_) => panic!(
            "task run {} has the suspect count {}, outside 0 to 2",
            attempt.task_run_id, attempt.suspect_count
        ),
    }
}

/// The settlement of the occupant of `share`: the exit of its child is
/// settled once for every occupant ([`WorkerCoordinator::settle_child_exit`]);
/// this occupant reads its own end from it.
///
/// # Panics
///
/// When the settlement has no end for the occupant: the settlement writes
/// one end for each occupant of the exit.
pub(super) async fn settle_exit_share(
    coordinator: &WorkerCoordinator,
    dispatched: &Dispatched,
    share: &ChildExitShare,
) -> Settlement {
    let exit = share.exit();
    let settled = exit
        .settle_once(|| settle_exit(coordinator, dispatched, exit))
        .await;
    match settled.ends.get(&share.task_run_id()) {
        Some(settlement) => *settlement,
        None => panic!(
            "the settlement of a child exit has no end for its occupant {}",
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
pub(super) async fn settle_wake_up_exit_share(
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
        wake_up_ends: settlement.wake_up_outcomes.into_iter().collect(),
    }
}
