//! The lost ends: begun attempts that the database gives to this worker while
//! the worker has no claim of them any more. A failover to a standby that did
//! not have the commit of an end leaves such an attempt: the worker wrote the
//! end, got its confirmation and settled the claim, and the new primary shows
//! the attempt begun. The reaper ends the attempts of dead workers only, so
//! the worker looks for its own lost ends.
//!
//! A look reads the begun attempts of the worker and, after the answer, drops
//! each one whose claim the worker holds or lost sight of
//! ([`crate::worker::held_claims`]): the hold of an attempt starts before its
//! begin is sent, so an attempt that runs here is held when the answer comes.
//! An attempt that is left is ended when a second look, at least
//! [`LostEndRule::confirm_after`] later, finds it again. The end keeps the
//! retry rule of a lost attempt.
//!
//! A wake-up can lose its end in the same way. The look after a reconnect of the listener
//! releases it. A stop that comes before that look releases it itself
//! ([`WorkerCoordinator::release_lost_wake_ups_at_the_stop`]).
//!
//! The worker looks at three moments: after its listener reconnected, once in
//! each [`LostEndRule::look_every`], and at its stop, when an entry that it does
//! not hold keeps it from writing its stop.
//!
//! A failover can lose a registration too, and the sequence then gives the
//! same worker number to another process. A look therefore reads only while the
//! worker row still has the start time of this process.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};

use super::{WorkerCoordinator, WorkerCoordinatorError};
use crate::worker::held_claims::ClaimKey;
use crate::worker::recovery::{read_begun_attempts_of_registration, DeadWorkerBegunAttempt};
use perennial_core_durable::durable::wake_up::release_unheld_wake_ups_of_registration;
use perennial_core_model::core::logged_step::LoggedStep;
use perennial_core_model::core::worker_liveness::WorkerLivenessTiming;
use perennial_core_store::broker::terminalization::LostWorkCause;

/// When a worker looks for its lost ends, and as which registration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct LostEndRule {
    /// `perennial_workers.booted_at` of the registration of this process.
    pub(crate) booted_at: DateTime<Utc>,
    /// The least time between the two looks that find a lost end.
    pub(crate) confirm_after: Duration,
    /// The wait after a look that found nothing.
    pub(crate) look_every: Duration,
}

impl LostEndRule {
    /// The rule of a worker with `timing`: a lost end is confirmed after one
    /// beat or one kill wait of a child, whichever is longer, and a quiet
    /// worker looks once in each death span. Pure.
    pub(crate) fn of_timing(booted_at: DateTime<Utc>, timing: &WorkerLivenessTiming) -> Self {
        Self {
            booted_at,
            confirm_after: timing.beat_interval.max(timing.child_kill_wait),
            look_every: timing.death_span(),
        }
    }
}

/// The begun attempts that a look found with no claim, until a later look
/// finds them again or finds them gone.
#[derive(Debug)]
pub(crate) struct LostEndWatch {
    rule: LostEndRule,
    next_look_at: Instant,
    /// Each candidate and the look that found it first. At most the entries of
    /// one look.
    candidates: HashMap<ClaimKey, Instant>,
}

impl LostEndWatch {
    /// A watch whose first look is due one [`LostEndRule::look_every`] after `now`.
    pub(crate) fn start(rule: LostEndRule, now: Instant) -> Self {
        Self {
            rule,
            next_look_at: now + rule.look_every,
            candidates: HashMap::new(),
        }
    }

    /// When the next look is due.
    pub(crate) fn next_look_at(&self) -> Instant {
        self.next_look_at
    }

    /// Takes `found`, every begun attempt without a claim of the look at `now`,
    /// as the candidates, and gives those that an earlier look found at least
    /// [`LostEndRule::confirm_after`] before. A candidate that is not in
    /// `found` is forgotten.
    fn confirm(
        &mut self,
        mut found: Vec<DeadWorkerBegunAttempt>,
        now: Instant,
    ) -> Vec<DeadWorkerBegunAttempt> {
        let before = std::mem::take(&mut self.candidates);
        let confirm_after = self.rule.confirm_after;
        found.retain(|entry| {
            let key = claim_key(entry);
            let first_found = before.get(&key).copied().unwrap_or(now);
            let _absent = self.candidates.insert(key, first_found);
            now.saturating_duration_since(first_found) >= confirm_after
        });
        found
    }
}

/// The claim of `entry`. Pure.
fn claim_key(entry: &DeadWorkerBegunAttempt) -> ClaimKey {
    (entry.task_run_id, entry.claim_generation)
}

impl WorkerCoordinator {
    /// Asks for a look now: the listener reconnected, so the database can be
    /// another server. Asks that no look answered yet count as one.
    pub(crate) fn ask_lost_end_look(&self) {
        self.lost_end_look.notify_one();
    }

    /// Waits until a look is asked for ([`Self::ask_lost_end_look`]). Cancel safe.
    pub(crate) async fn lost_end_look_asked(&self) {
        self.lost_end_look.notified().await;
    }

    /// One look at `now` (module doc): ends the lost ends that `watch` confirms
    /// and gives how many it ended. Sets the next look: after
    /// [`LostEndRule::confirm_after`] when this one found a candidate or
    /// failed, else after [`LostEndRule::look_every`].
    ///
    /// Errors: the read or the end batch failed
    /// ([`WorkerCoordinatorError::Broker`]); the candidates stay, and the next
    /// look tries again. Some of the ends can have committed.
    pub(crate) async fn look_for_lost_ends(
        &self,
        watch: &mut LostEndWatch,
        now: Instant,
    ) -> Result<u64, WorkerCoordinatorError> {
        watch.next_look_at = now + watch.rule.confirm_after;
        let found = self.begun_without_claim(watch.rule.booted_at).await?;
        if found.is_empty() {
            watch.candidates.clear();
            watch.next_look_at = now + watch.rule.look_every;
            return Ok(0);
        }
        let confirmed = watch.confirm(found, now);
        self.end_as_lost(&confirmed).await
    }

    /// Ends every lost end at the stop of the worker, and gives how many it
    /// ended. One look is enough: the end path is closed and every attempt of
    /// the worker is over, so no end is on its way.
    ///
    /// Errors: as [`Self::look_for_lost_ends`]; the reaper ends the attempts
    /// once the worker is declared dead.
    pub(crate) async fn end_lost_ends_at_the_stop(
        &self,
        booted_at: DateTime<Utc>,
    ) -> Result<u64, WorkerCoordinatorError> {
        let found = self.begun_without_claim(booted_at).await?;
        self.end_as_lost(&found).await
    }

    /// Releases every wake-up that the database shows claimed by the registration
    /// `booted_at` of this worker, at its stop, and gives how many it released. The
    /// worker holds none any more: the end of such a wake-up was lost by a failover. Its
    /// run is due at once for any worker. A wake-up that a killed child may still run
    /// stays.
    ///
    /// Errors: the read or a release failed ([`WorkerCoordinatorError::Broker`]); the
    /// reaper releases the rest once the worker is declared dead.
    pub(crate) async fn release_lost_wake_ups_at_the_stop(
        &self,
        booted_at: DateTime<Utc>,
    ) -> Result<usize, WorkerCoordinatorError> {
        let kept = self.wake_up_reconcile.kept_runs(&HashSet::new());
        let released = release_unheld_wake_ups_of_registration(
            &self.main_pool,
            self.log,
            (self.worker_id, booted_at),
            &kept,
            LostWorkCause::NotHeldByWorker,
        )
        .await?;
        self.count_recorded_steps(&released.released).await;
        Ok(released.released_unhosted)
    }

    /// The begun attempts of the registration `booted_at` of this worker that
    /// it neither holds nor lost sight of. Reads at most the entries of one
    /// step of the reaper more than the worker has claims, so its own claims
    /// never fill the read.
    async fn begun_without_claim(
        &self,
        booted_at: DateTime<Utc>,
    ) -> Result<Vec<DeadWorkerBegunAttempt>, WorkerCoordinatorError> {
        let claims = i64::try_from(self.held_claims.known()).unwrap_or(i64::MAX);
        let at_most = claims.saturating_add(self.reaper_options.reap.max_entries_per_step.max(1));
        let mut begun = read_begun_attempts_of_registration(
            &self.main_pool,
            self.log,
            self.worker_id,
            booted_at,
            at_most,
        )
        .await?;
        // After the answer: the hold of an attempt starts before its begin.
        self.held_claims.retain_unknown(&mut begun, claim_key);
        Ok(begun)
    }

    async fn end_as_lost(
        &self,
        lost: &[DeadWorkerBegunAttempt],
    ) -> Result<u64, WorkerCoordinatorError> {
        for entry in lost {
            let step = LoggedStep::of_claim(entry.workflow_run_id);
            tracing::error!(
                task_run_id = %entry.task_run_id,
                attempt = i64::from(entry.attempt),
                workflow_run_id = step.run_field(),
                step_seq = step.seq_field(),
                attempt_claim_generation = entry.claim_generation,
                "the database shows an attempt of task run {} begun by this worker, and the \
                 worker does not hold it: a failover may have lost its end; the worker ends it \
                 as lost",
                entry.task_run_id
            );
        }
        let cause = LostWorkCause::NotHeldByWorker;
        let ended = self
            .releaser
            .end_lost_attempts(&self.main_pool, self.log, self.worker_id, lost, cause)
            .await?;
        Ok(ended)
    }
}
