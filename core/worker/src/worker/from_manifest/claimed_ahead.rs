//! The attempts that the worker claimed beyond its free seats (the
//! claim-ahead option of the profile), and the attempts whose begin got no
//! reply.
//!
//! A claim-ahead attempt is claimed, not begun: its task run reads
//! `claimed`, and the claim renewal keeps its lease ([`HeldClaims`]) while
//! it waits. When a seat of its mode is free, the seat filler
//! ([`super::seat_filler`]) or the claim loop takes it out of the buffer, begins
//! it and sends it to its pool, so a run shows `running` only from the begin and
//! its dispatch phase (claim to begin) covers the wait. A begin that got no reply may have committed: its attempt waits here
//! for the same begin again, which tells. A worker that stops releases every
//! attempt of the buffer, which then waits for any worker to claim it again.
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

use std::collections::HashMap;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use uuid::Uuid;

use crate::worker::claim_pass::ClaimedAheadAttempt;
use crate::worker::executor::slots::FreeCapacity;
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_store::broker::claim_plan::{ClaimPlan, ClaimRoute};
use perennial_core_telemetry::telemetry::labels::ClaimReleaseReason;

/// One claim-ahead attempt with the instant the worker began holding it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeldAhead {
    pub attempt: ClaimedAheadAttempt,
    held_since: Instant,
}

/// Attempts drained from [`ClaimedAhead`] in one pass: those a free seat of
/// their routed budget takes now, and those that must be released (unserved
/// mode or held past the hold bound).
#[derive(Debug, Default)]
pub(super) struct TakenAhead {
    pub(super) to_begin: Vec<HeldAhead>,
    pub(super) to_release: Vec<NotBegunAhead>,
}

/// How long each attempt of one begin has waited, in the order in which they
/// waited. The attempts themselves are in the begin.
#[derive(Debug)]
pub(super) struct WaitsOfABegin(Vec<(Uuid, Instant)>);

impl WaitsOfABegin {
    /// The attempts `entries` for their begin, and their waits.
    pub fn of(entries: Vec<HeldAhead>) -> (Vec<ClaimedAheadAttempt>, Self) {
        let waits = entries
            .iter()
            .map(|entry| (entry.attempt.read.claimed.task_run_id, entry.held_since))
            .collect();
        let attempts = entries.into_iter().map(|entry| entry.attempt).collect();
        (attempts, Self(waits))
    }

    /// The attempts `unanswered`, whose begin gave no answer, as they waited
    /// before it.
    pub(super) fn waiting_again(self, unanswered: Vec<ClaimedAheadAttempt>) -> Vec<HeldAhead> {
        let mut by_run: HashMap<Uuid, ClaimedAheadAttempt> = unanswered
            .into_iter()
            .map(|attempt| (attempt.read.claimed.task_run_id, attempt))
            .collect();
        self.0
            .into_iter()
            .filter_map(|(run, held_since)| {
                by_run.remove(&run).map(|attempt| HeldAhead {
                    attempt,
                    held_since,
                })
            })
            .collect()
    }
}

/// A claimed attempt that waited in the worker and that the worker releases
/// with no begin, for `reason`.
#[derive(Debug)]
pub(super) struct NotBegunAhead {
    pub attempt: ClaimedAheadAttempt,
    pub reason: ClaimReleaseReason,
}

impl TakenAhead {
    /// Whether nothing was taken.
    pub fn is_empty(&self) -> bool {
        self.to_begin.is_empty() && self.to_release.is_empty()
    }

    /// The places that the attempts to begin take under `plan`. Pure.
    pub fn places(&self, plan: ClaimPlan) -> FreeCapacity {
        let mut places = FreeCapacity {
            isolated: 0,
            shared_async: 0,
            shared_thread: 0,
        };
        for entry in &self.to_begin {
            match plan.route(entry.attempt.read.claimed.execution_mode) {
                ClaimRoute::ServedBy(ExecutionMode::Isolated) => places.isolated += 1,
                ClaimRoute::ServedBy(ExecutionMode::SharedAsync) => places.shared_async += 1,
                ClaimRoute::ServedBy(ExecutionMode::SharedThread) => places.shared_thread += 1,
                // Such an attempt is released and takes no place.
                ClaimRoute::NotServed => {}
            }
        }
        places
    }
}

/// The waiting attempts of a worker, oldest first.
#[derive(Debug, Default)]
pub(super) struct ClaimedAhead {
    held: Mutex<Vec<HeldAhead>>,
}

impl ClaimedAhead {
    fn held(&self) -> MutexGuard<'_, Vec<HeldAhead>> {
        self.held.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Keeps `attempts`, after the attempts that are held, stamped with `now`.
    pub fn keep(&self, attempts: Vec<ClaimedAheadAttempt>, now: Instant) {
        self.held()
            .extend(attempts.into_iter().map(|attempt| HeldAhead {
                attempt,
                held_since: now,
            }));
    }

    /// The attempts that wait.
    pub fn len(&self) -> usize {
        self.held().len()
    }

    /// The attempts routed to `budget` under `plan` that wait.
    pub(super) fn waiting_of(&self, budget: ExecutionMode, plan: ClaimPlan) -> u32 {
        let waiting = self
            .held()
            .iter()
            .filter(|entry| {
                plan.route(entry.attempt.read.claimed.execution_mode)
                    == ClaimRoute::ServedBy(budget)
            })
            .count();
        u32::try_from(waiting).unwrap_or(u32::MAX)
    }

    /// Takes out, oldest first, the attempts that the free seats `free` take
    /// via `plan.route`, and separates any unservable or over-age entries to
    /// release unstarted.
    pub(super) fn take_for(
        &self,
        free: FreeCapacity,
        plan: ClaimPlan,
        now: Instant,
        max_hold: Duration,
    ) -> TakenAhead {
        let mut left = free;
        let mut out = TakenAhead::default();
        let mut kept = Vec::new();
        let mut held = self.held();
        for entry in held.drain(..) {
            let class = entry.attempt.read.claimed.execution_mode;
            let budget = match plan.route(class) {
                ClaimRoute::ServedBy(budget) => budget,
                ClaimRoute::NotServed => {
                    out.to_release.push(NotBegunAhead {
                        attempt: entry.attempt,
                        reason: ClaimReleaseReason::NoSeat,
                    });
                    continue;
                }
            };
            if now.saturating_duration_since(entry.held_since) > max_hold {
                out.to_release.push(NotBegunAhead {
                    attempt: entry.attempt,
                    reason: ClaimReleaseReason::NotBegunInTime,
                });
                continue;
            }
            let places = match budget {
                ExecutionMode::Isolated => &mut left.isolated,
                ExecutionMode::SharedAsync => &mut left.shared_async,
                ExecutionMode::SharedThread => &mut left.shared_thread,
            };
            match places.checked_sub(1) {
                Some(rest) => {
                    *places = rest;
                    out.to_begin.push(entry);
                }
                None => kept.push(entry),
            }
        }
        *held = kept;
        out
    }

    /// Puts `attempts` back at the front, in their order, preserving each
    /// entry's original hold start instant so repeated begin failures cannot
    /// reset the hold bound.
    pub(super) fn put_back(&self, attempts: Vec<HeldAhead>) {
        let mut held = self.held();
        let later = std::mem::take(&mut *held);
        *held = attempts;
        held.extend(later);
    }

    /// Takes out every attempt: the worker stops.
    pub(super) fn take_all(&self) -> Vec<ClaimedAheadAttempt> {
        std::mem::take(&mut *self.held())
            .into_iter()
            .map(|entry| entry.attempt)
            .collect()
    }
}

#[cfg(test)]
pub(super) mod tests {
    use chrono::Utc;
    use uuid::Uuid;

    use super::*;
    use crate::worker::claim_pass::ReadAttempt;
    use crate::worker::held_claims::HeldClaims;
    use perennial_core_model::core::task::execution::ExecutionMode;
    use perennial_core_store::broker::claims::{ClaimedAttempt, ReplacedAttempt};

    /// An attempt of a plain send, claimed ahead.
    pub(in crate::worker::from_manifest) fn attempt(mode: ExecutionMode) -> ClaimedAheadAttempt {
        let now = Utc::now();
        let task_run_id = Uuid::new_v4();
        ClaimedAheadAttempt {
            read: ReadAttempt {
                hold: HeldClaims::default().hold(task_run_id, 1),
                claimed: ClaimedAttempt {
                    task_run_id,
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
                    sent_alone: perennial_core_store::broker::claims::SentAlone::NotSent,
                    placement:
                        perennial_core_store::broker::claims::ClaimedPlacement::SharesProcess,
                    retention_class_id: 1,
                    queue_stripe: None,
                    cluster_stripe: None,
                },
                options_id: 0,
                options_encoded: Vec::new(),
                max_attempts: 1,
                deadline_scope: None,
                trace_id: None,
                trace_carrier: None,
                rerun_root_task_run_id: None,
                lineage: perennial_core_model::core::task::AttemptLineage::of_plain_send(),
                tree_root: perennial_core_model::core::value_codec::CodecRoot::task_run(Uuid::nil()),
                key: perennial_core_store::broker::terminalization::RunKey::NotRead,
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

    /// The attempts of `taken` to release, and why.
    fn released(taken: &TakenAhead) -> Vec<(Uuid, ClaimReleaseReason)> {
        taken
            .to_release
            .iter()
            .map(|left| (left.attempt.read.claimed.task_run_id, left.reason))
            .collect()
    }

    fn held_ids_of(entries: &[HeldAhead]) -> Vec<Uuid> {
        entries
            .iter()
            .map(|entry| entry.attempt.read.claimed.task_run_id)
            .collect()
    }

    /// The free seats of each mode take that many attempts of the mode,
    /// oldest first; the others stay, in their order.
    #[test]
    fn the_free_seats_of_each_mode_take_its_oldest_attempts_and_the_others_stay() {
        let plan = ClaimPlan::for_children(1, 1, 1);
        let now = Instant::now();
        let max_hold = Duration::from_secs(180);
        let ahead = ClaimedAhead::default();
        let held = [
            attempt(ExecutionMode::Isolated),
            attempt(ExecutionMode::SharedAsync),
            attempt(ExecutionMode::Isolated),
            attempt(ExecutionMode::Isolated),
        ];
        let held_ids = ids(&held);
        ahead.keep(held.to_vec(), now);
        assert_eq!(ahead.waiting_of(ExecutionMode::Isolated, plan), 3);
        assert_eq!(ahead.waiting_of(ExecutionMode::SharedThread, plan), 0);

        let taken = ahead.take_for(
            FreeCapacity {
                isolated: 2,
                shared_async: 0,
                shared_thread: 5,
            },
            plan,
            now,
            max_hold,
        );
        assert!(taken.to_release.is_empty());
        assert_eq!(held_ids_of(&taken.to_begin), vec![held_ids[0], held_ids[2]]);
        assert_eq!(ahead.len(), 2);
        assert_eq!(ids(&ahead.take_all()), vec![held_ids[1], held_ids[3]]);
        assert_eq!(ahead.len(), 0);
    }

    /// Attempts put back after a failed begin return to the front and keep
    /// their original hold start instant.
    #[test]
    fn attempts_put_back_after_a_failed_begin_return_to_the_front() {
        let plan = ClaimPlan::for_children(1, 1, 1);
        let start = Instant::now();
        let max_hold = Duration::from_secs(180);
        let ahead = ClaimedAhead::default();
        let held = [
            attempt(ExecutionMode::Isolated),
            attempt(ExecutionMode::Isolated),
            attempt(ExecutionMode::Isolated),
        ];
        let held_ids = ids(&held);
        ahead.keep(held.to_vec(), start);
        let taken = ahead.take_for(
            FreeCapacity {
                isolated: 2,
                shared_async: 0,
                shared_thread: 0,
            },
            plan,
            start,
            max_hold,
        );
        ahead.put_back(taken.to_begin);
        assert_eq!(ids(&ahead.take_all()), held_ids);
    }

    /// Fallback-routed attempts count toward and take from their serving
    /// budget (`Isolated` for `SharedThread` when `shared_thread == 0`), while
    /// unserved modes and attempts held past `max_hold` are released.
    #[test]
    fn fallback_attempts_use_routed_budget_and_unbeginnable_claims_are_released() {
        let fallback_plan = ClaimPlan::for_children(1, 1, 0);
        let start = Instant::now();
        let max_hold = Duration::from_secs(60);
        let ahead = ClaimedAhead::default();
        let st1 = attempt(ExecutionMode::SharedThread);
        let st2 = attempt(ExecutionMode::SharedThread);
        let id1 = st1.read.claimed.task_run_id;
        let id2 = st2.read.claimed.task_run_id;
        ahead.keep(vec![st1, st2], start);
        assert_eq!(ahead.waiting_of(ExecutionMode::Isolated, fallback_plan), 2);
        assert_eq!(
            ahead.waiting_of(ExecutionMode::SharedThread, fallback_plan),
            0
        );

        let first = ahead.take_for(
            FreeCapacity {
                isolated: 1,
                shared_async: 4,
                shared_thread: 0,
            },
            fallback_plan,
            start + Duration::from_secs(5),
            max_hold,
        );
        assert_eq!(held_ids_of(&first.to_begin), vec![id1]);
        assert!(first.to_release.is_empty());

        // Put st1 back; past max_hold both st1 and st2 are released instead of held forever.
        ahead.put_back(first.to_begin);
        let expired = ahead.take_for(
            FreeCapacity {
                isolated: 0,
                shared_async: 4,
                shared_thread: 0,
            },
            fallback_plan,
            start + max_hold + Duration::from_secs(1),
            max_hold,
        );
        assert!(expired.to_begin.is_empty());
        assert_eq!(
            released(&expired),
            vec![
                (id1, ClaimReleaseReason::NotBegunInTime),
                (id2, ClaimReleaseReason::NotBegunInTime),
            ]
        );
        assert_eq!(ahead.len(), 0);

        // An unserved mode is immediately released even before max_hold.
        let shared_only = ClaimPlan::for_children(0, 1, 0);
        let st3 = attempt(ExecutionMode::SharedThread);
        let id3 = st3.read.claimed.task_run_id;
        ahead.keep(vec![st3], start);
        let unserved = ahead.take_for(
            FreeCapacity {
                isolated: 0,
                shared_async: 4,
                shared_thread: 0,
            },
            shared_only,
            start,
            max_hold,
        );
        assert!(unserved.to_begin.is_empty());
        assert_eq!(released(&unserved), vec![(id3, ClaimReleaseReason::NoSeat)]);
    }
}
