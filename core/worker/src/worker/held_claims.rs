//! The claims that the worker holds: each attempt from its claim until its
//! end or its release was written or given up.
//!
//! Every value of the worker that stands for one attempt (a claimed attempt
//! whose task run was read, a begun attempt, a claim to release) carries a
//! [`HeldClaim`]. The claim is held while one of these values lives, so a
//! part of the worker that drops an attempt cannot leave its claim marked as
//! held, and a part that still works on an attempt cannot lose the mark. The
//! hold starts before the begin of the attempt is sent.
//!
//! The part that writes the end or the release of an attempt, or learns that
//! nothing is owed, says so ([`HeldClaim::settled`]). A claim whose hold drops
//! with no such word is unsettled: the worker lost sight of an entry that may
//! be begun, and no other actor ends a begun entry of a live worker.
//!
//! Four readers:
//! - the claim of the worker skips the runs of the held claims
//!   ([`HeldClaims::runs`]): a run has at most one attempt held by one
//!   worker;
//! - the renewal turn renews the lease of each attempt that waits, claimed,
//!   for its begin ([`HeldClaims::renewal_set`]), at an interval below the
//!   claim lease ([`perennial_core_store::broker::claims::renew_attempt_leases`]). It renews
//!   no claim that waits longer than `max_claim_renew_age`, so a claim that
//!   never begins is left to its lease and the lease expiry pass. It does not
//!   end the hold of a claim that another worker took back: the attempt waits
//!   for a seat, so its run cannot begin here before one is free. The begin
//!   comes first then, the database refuses it, and the hold ends with it;
//! - the recovery turn ends the begun entries of the unsettled claims
//!   ([`crate::worker::worker::WorkerCoordinator::end_unsettled_attempts`]);
//! - the look for lost ends takes a begun entry of the worker that is neither
//!   held nor unsettled for one whose end a failover lost
//!   ([`crate::worker::worker::lost_ends`]).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use uuid::Uuid;

use crate::worker::executor::slots::Settlement;

/// The fence of one claim: its task run and its claim generation.
pub type ClaimKey = (Uuid, i64);

/// Where the attempt of a held claim is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HeldAs {
    /// The claim pass works on the attempt, its begin answered, or its
    /// release comes next: its lease is not renewed.
    InWork,
    /// The attempt waits, claimed, for its begin since this instant: its
    /// lease is renewed.
    WaitingForBegin { since: Instant },
    /// Nothing more is owed for the claim.
    Settled,
}

/// The claims of one worker.
#[derive(Debug, Default)]
struct Claims {
    held: HashMap<ClaimKey, HeldAs>,
    /// The claims whose hold dropped unsettled, and when it dropped.
    unsettled: HashMap<ClaimKey, Instant>,
}

/// What one renewal turn does with the held claims.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RenewalSet {
    /// The `(task run, claim generation)` pairs to renew.
    pub renew: Vec<ClaimKey>,
    /// The claims that wait longer than the renewal age bound: not renewed,
    /// left to expire.
    pub left_to_expire: usize,
}

/// The claims that the worker holds, and those that it lost sight of. Clones
/// share one set. The held claims are bounded by the attempts of the worker:
/// its seats, its claim-ahead room and one claim pass. Each unsettled claim is
/// one entry of the worker that no write ended, until the recovery turn finds
/// it no longer begun.
#[derive(Debug, Clone, Default)]
pub struct HeldClaims(Arc<Mutex<Claims>>);

impl HeldClaims {
    fn lock(&self) -> MutexGuard<'_, Claims> {
        // A poisoned lock means a panic while it was held; the maps are still
        // valid values.
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Holds the claim `claim_generation` of `task_run_id`, until the last
    /// clone of the returned hold drops. Its lease is not renewed until
    /// [`HeldClaim::renew_lease_from`].
    ///
    /// # Panics
    ///
    /// When the claim is held already: one claim gives one generation, and
    /// the claim skips the runs whose claims the worker holds.
    pub fn hold(&self, task_run_id: Uuid, claim_generation: i64) -> HeldClaim {
        let key = (task_run_id, claim_generation);
        if self.lock().held.insert(key, HeldAs::InWork).is_some() {
            panic!(
                "the claim {claim_generation} of task run {task_run_id} was given to this worker \
                 while it held the same claim"
            );
        }
        HeldClaim(Arc::new(HoldOfClaim {
            claims: self.clone(),
            key,
        }))
    }

    /// The task runs of the held claims: the runs that the next claim of this
    /// worker skips.
    pub fn runs(&self) -> Vec<Uuid> {
        self.lock()
            .held
            .keys()
            .map(|(task_run_id, _)| *task_run_id)
            .collect()
    }

    /// The held claims of a renewal turn at `now`: every claim that waits for
    /// its begin for at most `max_age` is renewed, every one that waits
    /// longer is left to expire.
    pub fn renewal_set(&self, now: Instant, max_age: Duration) -> RenewalSet {
        let mut renew = Vec::new();
        let mut left_to_expire = 0_usize;
        for (key, held_as) in &self.lock().held {
            let since = match held_as {
                HeldAs::InWork | HeldAs::Settled => continue,
                HeldAs::WaitingForBegin { since } => *since,
            };
            match now.saturating_duration_since(since) <= max_age {
                true => renew.push(*key),
                false => left_to_expire += 1,
            }
        }
        renew.sort_unstable();
        RenewalSet {
            renew,
            left_to_expire,
        }
    }

    /// The claims whose hold dropped unsettled at least `span` before `now`,
    /// the longest unsettled first, at most `limit` of them.
    pub fn unsettled_for(&self, span: Duration, now: Instant, limit: usize) -> Vec<ClaimKey> {
        let mut unsettled: Vec<(Instant, ClaimKey)> = self
            .lock()
            .unsettled
            .iter()
            .filter(|(_, dropped_at)| now.saturating_duration_since(**dropped_at) >= span)
            .map(|(key, dropped_at)| (*dropped_at, *key))
            .collect();
        unsettled.sort_unstable();
        unsettled
            .into_iter()
            .take(limit)
            .map(|(_, key)| key)
            .collect()
    }

    /// How many claims the worker holds or lost sight of.
    pub fn known(&self) -> usize {
        let claims = self.lock();
        claims.held.len() + claims.unsettled.len()
    }

    /// Takes each entry out of `entries` whose claim the worker holds or lost
    /// sight of.
    pub fn retain_unknown<T>(&self, entries: &mut Vec<T>, claim_of: impl Fn(&T) -> ClaimKey) {
        let claims = self.lock();
        entries.retain(|entry| {
            let key = claim_of(entry);
            !claims.held.contains_key(&key) && !claims.unsettled.contains_key(&key)
        });
    }

    /// Forgets the unsettled claims `keys`: a read showed that the worker has
    /// no begun entry of them.
    pub fn forget_unsettled(&self, keys: &[ClaimKey]) {
        let mut claims = self.lock();
        for key in keys {
            let _dropped_at = claims.unsettled.remove(key);
        }
    }
}

/// One entry of [`HeldClaims`]; its drop takes the entry out.
struct HoldOfClaim {
    claims: HeldClaims,
    key: ClaimKey,
}

impl Drop for HoldOfClaim {
    fn drop(&mut self) {
        let mut claims = self.claims.lock();
        match claims.held.remove(&self.key) {
            Some(HeldAs::InWork | HeldAs::WaitingForBegin { .. }) => {
                let _absent = claims.unsettled.insert(self.key, Instant::now());
            }
            // Only this drop takes the entry out, so it is there.
            Some(HeldAs::Settled) | None => {}
        }
    }
}

/// The hold of the worker on one claim. The claim is held while a clone of
/// this value lives. Built only by [`HeldClaims::hold`].
#[derive(Clone)]
#[must_use = "the claim is held only while its hold lives"]
pub struct HeldClaim(Arc<HoldOfClaim>);

impl HeldClaim {
    /// The attempt waits, claimed, for its begin from `now` on: the renewal
    /// turn renews its lease.
    pub fn renew_lease_from(&self, now: Instant) {
        self.set(HeldAs::WaitingForBegin { since: now });
    }

    /// The begin of the attempt answered, or its release comes next: its
    /// lease is not renewed any more.
    pub fn stop_renewing(&self) {
        self.set(HeldAs::InWork);
    }

    /// Nothing more is owed for the claim: its end or its release is written,
    /// or its entry is not begun by this worker any more.
    pub fn settled(&self) {
        self.set(HeldAs::Settled);
    }

    /// Notes `settlement`, what the write of the end or of the release came
    /// to: the claim is settled unless the write left the row to recovery.
    pub fn settled_as(&self, settlement: Settlement) {
        match settlement {
            Settlement::Written(_) | Settlement::NotHeld | Settlement::RecordedByCancel => {
                self.settled();
            }
            Settlement::LeftToRecovery
            | Settlement::EndWriteSpanEnded(_)
            | Settlement::EndBatcherClosed(_)
            | Settlement::HeldEndsAtBound
            | Settlement::WriteFailed => {}
        }
    }

    /// Changes where the attempt is; a settled claim stays settled.
    fn set(&self, held_as: HeldAs) {
        let mut claims = self.0.claims.lock();
        let Some(now) = claims.held.get_mut(&self.0.key) else {
            panic!("a hold lives, and its claim {:?} is not held", self.0.key);
        };
        match now {
            HeldAs::Settled => {}
            HeldAs::InWork | HeldAs::WaitingForBegin { .. } => *now = held_as,
        }
    }
}

/// Two holds are equal when they hold the same claim.
impl PartialEq for HeldClaim {
    fn eq(&self, other: &Self) -> bool {
        self.0.key == other.0.key
    }
}

impl Eq for HeldClaim {}

impl fmt::Debug for HeldClaim {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (task_run_id, claim_generation) = self.0.key;
        formatter
            .debug_struct("HeldClaim")
            .field("task_run_id", &task_run_id)
            .field("claim_generation", &claim_generation)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::worker::executor::slots::WrittenEnd;

    const MAX_AGE: Duration = Duration::from_secs(180);
    const SPAN: Duration = Duration::from_secs(150);

    /// A claim is held while one clone of its hold lives, whichever part of
    /// the worker keeps it.
    #[test]
    fn a_claim_is_held_until_the_last_clone_of_its_hold_drops() {
        let claims = HeldClaims::default();
        let run = Uuid::from_u128(1);
        let first = claims.hold(run, 7);
        let second = first.clone();
        drop(first);
        assert_eq!(claims.runs(), vec![run]);
        drop(second);
        assert!(claims.runs().is_empty());
    }

    #[test]
    #[should_panic(expected = "was given to this worker while it held the same claim")]
    fn a_second_hold_of_a_held_claim_fails_loud() {
        let claims = HeldClaims::default();
        let run = Uuid::from_u128(1);
        let _first = claims.hold(run, 7);
        let _second = claims.hold(run, 7);
    }

    #[test]
    fn a_claim_that_waits_for_its_begin_is_renewed_with_its_generation() {
        let claims = HeldClaims::default();
        let now = Instant::now();
        let run = Uuid::from_u128(1);
        let waiting = claims.hold(run, 7);
        waiting.renew_lease_from(now);
        let _in_the_claim_pass = claims.hold(Uuid::from_u128(2), 8);
        assert_eq!(
            claims.renewal_set(now + Duration::from_secs(10), MAX_AGE),
            RenewalSet {
                renew: vec![(run, 7)],
                left_to_expire: 0,
            }
        );
    }

    #[test]
    fn a_claim_that_waits_longer_than_the_age_bound_is_left_to_expire() {
        let claims = HeldClaims::default();
        let now = Instant::now();
        let older = claims.hold(Uuid::from_u128(1), 7);
        older.renew_lease_from(now);
        let newer = claims.hold(Uuid::from_u128(2), 8);
        newer.renew_lease_from(now + Duration::from_secs(100));
        assert_eq!(
            claims.renewal_set(now + Duration::from_secs(200), MAX_AGE),
            RenewalSet {
                renew: vec![(Uuid::from_u128(2), 8)],
                left_to_expire: 1,
            }
        );
    }

    /// A begun attempt stays held, and its lease is not renewed; a dropped
    /// claim is neither held nor renewed.
    #[test]
    fn a_claim_whose_begin_answered_stays_held_and_is_not_renewed() {
        let claims = HeldClaims::default();
        let now = Instant::now();
        let run = Uuid::from_u128(1);
        let held = claims.hold(run, 7);
        held.renew_lease_from(now);
        held.stop_renewing();
        let nothing_to_renew = RenewalSet {
            renew: Vec::new(),
            left_to_expire: 0,
        };
        assert_eq!(claims.renewal_set(now, MAX_AGE), nothing_to_renew);
        assert_eq!(claims.runs(), vec![run]);
        held.renew_lease_from(now);
        drop(held);
        assert_eq!(claims.renewal_set(now, MAX_AGE), nothing_to_renew);
    }

    /// A claim whose hold drops with no settlement is named once `SPAN`
    /// passed since the drop, the oldest first, until it is forgotten.
    #[test]
    fn a_claim_dropped_unsettled_is_named_after_the_span_until_it_is_forgotten() {
        let claims = HeldClaims::default();
        let first = (Uuid::from_u128(1), 7);
        let second = (Uuid::from_u128(2), 8);
        drop(claims.hold(first.0, first.1));
        drop(claims.hold(second.0, second.1));
        let dropped = Instant::now();

        assert!(claims.unsettled_for(SPAN, dropped, 10).is_empty());
        let later = dropped + SPAN;
        assert_eq!(claims.unsettled_for(SPAN, later, 10), vec![first, second]);
        assert_eq!(claims.unsettled_for(SPAN, later, 1), vec![first]);

        claims.forget_unsettled(&[first]);
        assert_eq!(claims.unsettled_for(SPAN, later, 10), vec![second]);
    }

    /// An attempt that a part of the worker still holds is never unsettled,
    /// however long it runs.
    #[test]
    fn a_held_claim_is_never_unsettled() {
        let claims = HeldClaims::default();
        let held = claims.hold(Uuid::from_u128(1), 7);
        let clone = held.clone();
        drop(held);
        let later = Instant::now() + SPAN * 100;
        assert!(claims.unsettled_for(SPAN, later, 10).is_empty());
        clone.settled();
    }

    /// A settlement that wrote the end, or found nothing owed, settles the
    /// claim; one that left the row to recovery does not. A settled claim
    /// stays settled.
    #[test]
    fn a_claim_is_settled_by_a_written_settlement_only() {
        let later = || Instant::now() + SPAN;
        for settlement in [
            Settlement::Written(WrittenEnd::ClaimReleased),
            Settlement::NotHeld,
            Settlement::RecordedByCancel,
        ] {
            let claims = HeldClaims::default();
            let held = claims.hold(Uuid::from_u128(1), 7);
            held.settled_as(settlement);
            held.stop_renewing();
            drop(held);
            assert!(
                claims.unsettled_for(SPAN, later(), 10).is_empty(),
                "{settlement:?}"
            );
        }
        for settlement in [
            Settlement::LeftToRecovery,
            Settlement::HeldEndsAtBound,
            Settlement::WriteFailed,
        ] {
            let claims = HeldClaims::default();
            let held = claims.hold(Uuid::from_u128(1), 7);
            held.settled_as(settlement);
            drop(held);
            assert_eq!(
                claims.unsettled_for(SPAN, later(), 10),
                vec![(Uuid::from_u128(1), 7)],
                "{settlement:?}"
            );
        }
    }
}
