//! The delays of the claimed wake-ups that a worker gives back because another
//! session holds the run, or because the database refused the begin.
//!
//! The first time, the wake-up is due again after [`FIRST_DELAY`]; each further
//! time of the same run doubles the delay, up to [`LONGEST_DELAY`]. So a session
//! that holds a run for long costs the worker one lock wait for each delay.
//! A wake-up of the run that begins ends the row.
//!
//! A give-back can fail: the session holds the queue entry too, or the
//! connection is lost. The entry then stays claimed by the worker, and the claim
//! lease does not end it while the worker gives beats. So the worker keeps the
//! claim ([`KeptClaims`]) and tries the give-back again at its first claim step
//! after the delay of the run: also here at most one lock wait for each delay.
//! Nothing wakes the claim loop for a kept claim. An idle worker makes a claim
//! step at least every
//! [`CLAIM_POLL_INTERVAL`](crate::worker::config::CLAIM_POLL_INTERVAL), and
//! sooner at a doorbell.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::{HashMap, HashSet};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use uuid::Uuid;

/// Engine tuning: a shorter first delay asks a run again whose lock is still
/// held; a longer one starts the run later after a short lock.
pub(super) const FIRST_DELAY: Duration = Duration::from_secs(1);

/// Engine tuning: the longest time that a run can wait after its lock came free,
/// against the lock waits of the workers while it is held.
const LONGEST_DELAY: Duration = Duration::from_secs(30);

/// A run whose wake-up was given back.
#[derive(Debug, Clone, Copy)]
struct GivenBack {
    delay: Duration,
    at: Instant,
}

/// The runs whose wake-ups this worker gave back lately.
#[derive(Debug, Default)]
pub(super) struct LockedRuns {
    runs: Mutex<HashMap<Uuid, GivenBack>>,
}

impl LockedRuns {
    /// The delay of the wake-up of `run` that is given back at `now`. It also
    /// forgets the runs that were due again for longer than [`LONGEST_DELAY`]:
    /// another worker took them, so the count of the runs stays small.
    pub(super) fn delay_of(&self, run: Uuid, now: Instant) -> Duration {
        let mut runs = self.lock();
        runs.retain(|_, given| {
            now.saturating_duration_since(given.at) <= given.delay + LONGEST_DELAY
        });
        let delay = match runs.get(&run) {
            Some(given) => given.delay.saturating_mul(2).min(LONGEST_DELAY),
            None => FIRST_DELAY,
        };
        let _earlier = runs.insert(run, GivenBack { delay, at: now });
        delay
    }

    /// Forgets `run`: its wake-up began.
    pub fn began(&self, run: Uuid) {
        let _given = self.lock().remove(&run);
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<Uuid, GivenBack>> {
        // No writer leaves the map half changed.
        self.runs.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The claim of the wake-up of one run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WakeUpClaim {
    pub run: Uuid,
    pub claim_generation: i64,
}

/// When the give-back of a kept claim is tried again.
#[derive(Debug, Clone, Copy)]
struct NextTry {
    claim_generation: i64,
    at: Instant,
}

/// The claimed wake-ups whose give-back failed. The list has one entry for each
/// run whose wake-up this worker claimed and could not give back: a later failure
/// of a run takes the place of the earlier one. Each entry leaves at its next try
/// that the database answers, also when a reconcile released its claim before.
///
/// A claim stays in the list while its give-back is tried, so a try that does not
/// end drops no claim.
#[derive(Debug, Default)]
pub(super) struct KeptClaims {
    by_run: Mutex<HashMap<Uuid, NextTry>>,
}

impl KeptClaims {
    /// Keeps `claim`: its give-back is due again at `at`.
    pub(super) fn keep_until(&self, claim: WakeUpClaim, at: Instant) {
        let next = NextTry {
            claim_generation: claim.claim_generation,
            at,
        };
        let _earlier = self.lock().insert(claim.run, next);
    }

    /// The claim whose next try was due first, of those that are due at `now`;
    /// `None` when none is due. It stays in the list.
    pub(super) fn first_due(&self, now: Instant) -> Option<WakeUpClaim> {
        self.lock()
            .iter()
            .filter(|(_, next)| next.at <= now)
            .min_by_key(|(_, next)| next.at)
            .map(|(&run, next)| WakeUpClaim {
                run,
                claim_generation: next.claim_generation,
            })
    }

    /// Forgets `claim`, whose give-back the database answered. A later claim of
    /// the same run stays.
    pub fn forget(&self, claim: WakeUpClaim) {
        self.lock().retain(|&run, next| {
            run != claim.run || next.claim_generation != claim.claim_generation
        });
    }

    /// The run of each kept claim.
    pub(super) fn runs(&self) -> HashSet<Uuid> {
        self.lock().keys().copied().collect()
    }

    /// Whether no claim is kept.
    pub fn is_empty(&self) -> bool {
        self.lock().is_empty()
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<Uuid, NextTry>> {
        // No writer leaves the map half changed.
        self.by_run.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const RUN: Uuid = Uuid::from_u128(1);

    const fn claim_of(run: Uuid, claim_generation: i64) -> WakeUpClaim {
        WakeUpClaim {
            run,
            claim_generation,
        }
    }

    #[test]
    fn the_claim_that_was_due_first_is_tried_first_and_none_before_its_time() {
        let kept = KeptClaims::default();
        let now = Instant::now();
        let (first, second) = (claim_of(RUN, 7), claim_of(Uuid::from_u128(2), 8));
        assert!(kept.is_empty());
        kept.keep_until(second, now + LONGEST_DELAY);
        kept.keep_until(first, now + FIRST_DELAY);

        assert_eq!(kept.first_due(now), None);
        assert_eq!(kept.first_due(now + FIRST_DELAY), Some(first));
        assert_eq!(kept.first_due(now + LONGEST_DELAY), Some(first));
        kept.forget(first);
        assert_eq!(kept.first_due(now + FIRST_DELAY), None);
        assert_eq!(kept.first_due(now + LONGEST_DELAY), Some(second));
        kept.forget(second);
        assert!(kept.is_empty());
    }

    #[test]
    fn a_claim_whose_try_did_not_end_is_due_again_at_once() {
        let kept = KeptClaims::default();
        let now = Instant::now();
        kept.keep_until(claim_of(RUN, 7), now);

        assert_eq!(kept.first_due(now), Some(claim_of(RUN, 7)));
        assert_eq!(kept.first_due(now), Some(claim_of(RUN, 7)));
    }

    #[test]
    fn the_answer_to_an_earlier_claim_does_not_forget_a_later_claim_of_its_run() {
        let kept = KeptClaims::default();
        let now = Instant::now();
        kept.keep_until(claim_of(RUN, 9), now);

        kept.forget(claim_of(RUN, 7));

        assert_eq!(kept.first_due(now), Some(claim_of(RUN, 9)));
    }

    #[test]
    fn a_second_failure_of_a_run_takes_the_place_of_the_first() {
        let kept = KeptClaims::default();
        let now = Instant::now();
        kept.keep_until(claim_of(RUN, 7), now);
        kept.keep_until(claim_of(RUN, 9), now + FIRST_DELAY);

        assert_eq!(kept.first_due(now), None);
        assert_eq!(kept.first_due(now + FIRST_DELAY), Some(claim_of(RUN, 9)));
        kept.forget(claim_of(RUN, 9));
        assert!(kept.is_empty());
    }

    #[test]
    fn each_delay_of_a_run_doubles_up_to_the_longest_one_until_the_run_begins() {
        let locked = LockedRuns::default();
        let mut now = Instant::now();
        for seconds in [1, 2, 4, 8, 16, 30, 30] {
            let delay = locked.delay_of(RUN, now);
            assert_eq!(delay, Duration::from_secs(seconds));
            now += delay;
        }
        assert_eq!(locked.delay_of(Uuid::from_u128(2), now), FIRST_DELAY);
        locked.began(RUN);
        assert_eq!(locked.delay_of(RUN, now), FIRST_DELAY);
    }

    #[test]
    fn a_run_that_did_not_come_back_is_forgotten() {
        let locked = LockedRuns::default();
        let now = Instant::now();
        let _first = locked.delay_of(RUN, now);
        let later = now + FIRST_DELAY + LONGEST_DELAY + Duration::from_millis(1);
        let _other = locked.delay_of(Uuid::from_u128(2), later);
        assert_eq!(locked.lock().len(), 1);
        assert_eq!(locked.delay_of(RUN, later), FIRST_DELAY);
    }
}
