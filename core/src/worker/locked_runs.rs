//! The delays of the claimed wake-ups that a worker gives back because another
//! session holds the run, or because the database refused the begin.
//!
//! The first time, the wake-up is due again after [`FIRST_DELAY`]; each further
//! time of the same run doubles the delay, up to [`LONGEST_DELAY`]. So a session
//! that holds a run for long costs the worker one lock wait for each delay.
//! A wake-up of the run that begins ends the row.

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

/// Engine tuning: a shorter first delay asks a run again whose lock is still
/// held; a longer one starts the run later after a short lock.
const FIRST_DELAY: Duration = Duration::from_secs(1);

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
    pub(super) fn began(&self, run: Uuid) {
        let _given = self.lock().remove(&run);
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<Uuid, GivenBack>> {
        // No writer leaves the map half changed.
        self.runs.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const RUN: Uuid = Uuid::from_u128(1);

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
