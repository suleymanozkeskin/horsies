//! The attempts that the worker claimed beyond its free seats (the
//! claim-ahead option of the profile).
//!
//! A claim-ahead attempt is claimed, not begun: its task run reads
//! `claimed`, and the claim renewal keeps its lease ([`HeldClaims`]) while
//! it waits. When a seat of its mode is free, the claim loop takes it out of
//! the buffer, begins it and sends it to its pool, so a run shows `running`
//! only from the begin and its dispatch phase (claim to begin) covers the
//! wait. A worker that stops releases every attempt of the buffer, which
//! then waits for any worker to claim it again.
//!
//! [`HeldClaims`]: crate::worker::held_claims::HeldClaims

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::{Mutex, MutexGuard, PoisonError};

use crate::worker::claim_pass::ClaimedAheadAttempt;
use crate::worker::executor::slots::{ExecutionMode, FreeCapacity};

/// The claim-ahead attempts of a worker, oldest claim first.
#[derive(Debug, Default)]
pub(super) struct ClaimedAhead {
    held: Mutex<Vec<ClaimedAheadAttempt>>,
}

impl ClaimedAhead {
    fn held(&self) -> MutexGuard<'_, Vec<ClaimedAheadAttempt>> {
        self.held.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Keeps `attempts`, after the attempts that are held.
    pub(super) fn keep(&self, attempts: Vec<ClaimedAheadAttempt>) {
        self.held().extend(attempts);
    }

    /// The attempts that wait.
    pub(super) fn len(&self) -> usize {
        self.held().len()
    }

    /// The attempts of `budget` that wait.
    pub(super) fn waiting_of(&self, budget: ExecutionMode) -> u32 {
        let waiting = self
            .held()
            .iter()
            .filter(|attempt| attempt.read.claimed.execution_mode == budget)
            .count();
        u32::try_from(waiting).unwrap_or(u32::MAX)
    }

    /// Takes out, oldest first, the attempts that the free seats `free`
    /// take: at most `free.of(mode)` attempts of each mode.
    pub(super) fn take_for(&self, free: FreeCapacity) -> Vec<ClaimedAheadAttempt> {
        let mut left = free;
        let mut taken = Vec::new();
        let mut kept = Vec::new();
        let mut held = self.held();
        for attempt in held.drain(..) {
            let class = attempt.read.claimed.execution_mode;
            let places = match class {
                ExecutionMode::Isolated => &mut left.isolated,
                ExecutionMode::SharedAsync => &mut left.shared_async,
                ExecutionMode::SharedThread => &mut left.shared_thread,
            };
            match places.checked_sub(1) {
                Some(rest) => {
                    *places = rest;
                    taken.push(attempt);
                }
                None => kept.push(attempt),
            }
        }
        *held = kept;
        taken
    }

    /// Puts `attempts` back at the front, in their order: their begin
    /// failed, and they stay claimed.
    pub(super) fn put_back(&self, attempts: Vec<ClaimedAheadAttempt>) {
        let mut held = self.held();
        let later = std::mem::take(&mut *held);
        *held = attempts;
        held.extend(later);
    }

    /// Takes out every attempt: the worker stops.
    pub(super) fn take_all(&self) -> Vec<ClaimedAheadAttempt> {
        std::mem::take(&mut *self.held())
    }
}

#[cfg(test)]
mod tests {
    use chrono::Utc;
    use uuid::Uuid;

    use super::*;
    use crate::broker::claims::{ClaimedAttempt, ReplacedAttempt};
    use crate::broker::registries::ExecutionMode;
    use crate::worker::claim_pass::ReadAttempt;

    fn attempt(mode: ExecutionMode) -> ClaimedAheadAttempt {
        let now = Utc::now();
        ClaimedAheadAttempt {
            read: ReadAttempt {
                claimed: ClaimedAttempt {
                    task_run_id: Uuid::new_v4(),
                    workflow_run_id: None,
                    limit_key_digest: None,
                    due_at: now,
                    claimed_at: now,
                    lease_until: now,
                    claim_generation: 1,
                    deadline: None,
                    route_id: 1,
                    queue_id: 1,
                    execution_mode: mode,
                    task_name_id: 1,
                    task_name: "t".to_owned(),
                    run_limit_id: None,
                    priority: 0,
                    attempt: 1,
                    claims: 1,
                    origin: 1,
                    suspect_count: 0,
                    retention_class_id: 1,
                    queue_stripe: None,
                    cluster_stripe: None,
                },
                options_encoded: Vec::new(),
                max_attempts: 1,
                deadline_scope: None,
                trace_id: None,
                trace_carrier: None,
                rerun_root_task_run_id: None,
                lineage: crate::core::task::AttemptLineage::of_plain_send(),
                tree_root: crate::core::value_codec::CodecRoot::task_run(Uuid::nil()),
                step_seq: None,
                replaced_attempt: ReplacedAttempt::FirstAttempt,
            },
            input: Vec::new(),
        }
    }

    fn ids(attempts: &[ClaimedAheadAttempt]) -> Vec<Uuid> {
        attempts
            .iter()
            .map(|attempt| attempt.read.claimed.task_run_id)
            .collect()
    }

    /// The free seats of each mode take that many attempts of the mode,
    /// oldest first; the others stay, in their order.
    #[test]
    fn the_free_seats_of_each_mode_take_its_oldest_attempts_and_the_others_stay() {
        let ahead = ClaimedAhead::default();
        let held = [
            attempt(ExecutionMode::Isolated),
            attempt(ExecutionMode::SharedAsync),
            attempt(ExecutionMode::Isolated),
            attempt(ExecutionMode::Isolated),
        ];
        let held_ids = ids(&held);
        ahead.keep(held.to_vec());
        assert_eq!(ahead.waiting_of(ExecutionMode::Isolated), 3);
        assert_eq!(ahead.waiting_of(ExecutionMode::SharedThread), 0);

        let taken = ahead.take_for(FreeCapacity {
            isolated: 2,
            shared_async: 0,
            shared_thread: 5,
        });
        assert_eq!(ids(&taken), vec![held_ids[0], held_ids[2]]);
        assert_eq!(ahead.len(), 2);
        assert_eq!(ids(&ahead.take_all()), vec![held_ids[1], held_ids[3]]);
        assert_eq!(ahead.len(), 0);
    }

    /// Attempts put back after a failed begin return to the front.
    #[test]
    fn attempts_put_back_after_a_failed_begin_return_to_the_front() {
        let ahead = ClaimedAhead::default();
        let held = [
            attempt(ExecutionMode::Isolated),
            attempt(ExecutionMode::Isolated),
            attempt(ExecutionMode::Isolated),
        ];
        let held_ids = ids(&held);
        ahead.keep(held.to_vec());
        let taken = ahead.take_for(FreeCapacity {
            isolated: 2,
            shared_async: 0,
            shared_thread: 0,
        });
        ahead.put_back(taken);
        assert_eq!(ids(&ahead.take_all()), held_ids);
    }
}
