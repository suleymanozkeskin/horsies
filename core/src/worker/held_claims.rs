//! The claimed attempts that the worker holds before their begin.
//!
//! An attempt that the worker claims and does not begin at once (the
//! fresh-process confirmation of a task, which begins only when its fresh
//! child is ready) keeps its claim while its `lease_until` lies ahead. The
//! worker renews that lease at an interval below the claim lease
//! ([`crate::broker::claims::renew_attempt_leases`]); it renews no claim
//! older than `max_claim_renew_age`, so a claim that never ends is left to
//! its lease and the lease expiry pass.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::HashMap;
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

use uuid::Uuid;

/// One claimed attempt of the worker, not begun.
#[derive(Debug, Clone, Copy)]
struct HeldClaim {
    claim_generation: i64,
    held_since: Instant,
}

/// What one renewal turn does with the held claims.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RenewalSet {
    /// The `(task run, claim generation)` pairs to renew.
    pub renew: Vec<(Uuid, i64)>,
    /// The held claims older than the renewal age bound: not renewed, left
    /// to expire.
    pub left_to_expire: usize,
}

/// The claimed, not begun attempts of the worker. At most the attempts that
/// the worker's pools hold for a begin: each is released when its begin
/// starts or its confirmation settles.
#[derive(Debug, Default)]
pub struct HeldClaims {
    held: Mutex<HashMap<Uuid, HeldClaim>>,
}

impl HeldClaims {
    /// Notes the claimed attempt `task_run_id` of `claim_generation`, held
    /// since `now`. A second note of the same run replaces the first.
    pub fn hold(&self, task_run_id: Uuid, claim_generation: i64, now: Instant) {
        self.held
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(
                task_run_id,
                HeldClaim {
                    claim_generation,
                    held_since: now,
                },
            );
    }

    /// Forgets the attempt `task_run_id`: its begin starts, or its claim
    /// ended. Forgetting a run that is not held does nothing.
    pub fn release(&self, task_run_id: Uuid) {
        self.held
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&task_run_id);
    }

    /// The held claims of a renewal turn at `now`: every claim held for at
    /// most `max_age` is renewed, every older one is left to expire. Pure.
    pub fn renewal_set(&self, now: Instant, max_age: Duration) -> RenewalSet {
        let held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
        let mut renew = Vec::with_capacity(held.len());
        let mut left_to_expire = 0_usize;
        for (task_run_id, claim) in held.iter() {
            match now.saturating_duration_since(claim.held_since) <= max_age {
                true => renew.push((*task_run_id, claim.claim_generation)),
                false => left_to_expire += 1,
            }
        }
        renew.sort_unstable();
        RenewalSet {
            renew,
            left_to_expire,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MAX_AGE: Duration = Duration::from_secs(180);

    #[test]
    fn a_held_claim_is_renewed_with_its_generation() {
        let held = HeldClaims::default();
        let now = Instant::now();
        let id = Uuid::from_u128(1);
        held.hold(id, 7, now);
        let set = held.renewal_set(now + Duration::from_secs(10), MAX_AGE);
        assert_eq!(
            set,
            RenewalSet {
                renew: vec![(id, 7)],
                left_to_expire: 0,
            }
        );
    }

    #[test]
    fn a_claim_older_than_the_age_bound_is_left_to_expire() {
        let held = HeldClaims::default();
        let now = Instant::now();
        held.hold(Uuid::from_u128(1), 7, now);
        held.hold(Uuid::from_u128(2), 8, now + Duration::from_secs(100));
        let set = held.renewal_set(now + Duration::from_secs(200), MAX_AGE);
        assert_eq!(
            set,
            RenewalSet {
                renew: vec![(Uuid::from_u128(2), 8)],
                left_to_expire: 1,
            }
        );
    }

    #[test]
    fn a_released_claim_is_not_renewed() {
        let held = HeldClaims::default();
        let now = Instant::now();
        let id = Uuid::from_u128(1);
        held.hold(id, 7, now);
        held.release(id);
        held.release(id);
        let set = held.renewal_set(now, MAX_AGE);
        assert!(set.renew.is_empty());
        assert_eq!(set.left_to_expire, 0);
    }

    #[test]
    fn a_second_hold_of_a_run_replaces_its_generation() {
        let held = HeldClaims::default();
        let now = Instant::now();
        let id = Uuid::from_u128(1);
        held.hold(id, 7, now);
        held.hold(id, 9, now);
        assert_eq!(held.renewal_set(now, MAX_AGE).renew, vec![(id, 9)]);
    }
}
