//! Graceful shutdown and drain time bounds for a worker process.
//!
//! Whether triggered by SIGTERM/SIGINT or an operator `drain_requested_at`
//! observed on a worker beat, graceful shutdown proceeds in order:
//! 1. The claim gate closes and any in-flight claim step completes
//!    ([`ClaimPassBound`]).
//! 2. Active seat occupants drain up to `shutdown_wait_limit`
//!    (`RecoveryConfig::shutdown_wait_limit_ms`, default 300 s).
//! 3. Any child processes still running past `shutdown_wait_limit` are killed
//!    and awaited up to [`CHILD_KILL_WAIT`] (5 s) before being marked
//!    `NOT_SEEN`.
//! 4. In-flight outcome / end writes flush within `end_write_drain`.
//! 5. Any remaining claimed queue entries owned by this worker are returned
//!    ([`OwnClaimsRelease`]).
//! 6. The dedicated beat writer and monotonic watchdog OS threads stop and
//!    join ([`LivenessStopBound`]).

use std::num::{NonZeroU32, NonZeroUsize};
use std::time::Duration;

use crate::core::config::RecoveryConfig;
use crate::db::WORST_END_AFTER_DEADLINE;
use crate::worker::liveness::{CHILD_KILL_WAIT, DEFAULT_WATCH_INTERVAL};
use crate::worker::recovery::DEFAULT_REAP_ENTRIES_PER_STEP;

#[cfg(test)]
mod tests;

/// Maximum rows handled by one claim-step statement when bounding an in-flight
/// claim pass.
pub(crate) const MAX_CLAIM_STEP_ROWS: usize = 1_000;

/// Maximum claimed entries returned in one release statement at worker stop.
pub(crate) const OWN_CLAIMS_RELEASE_BATCH_LIMIT: usize = DEFAULT_REAP_ENTRIES_PER_STEP as usize;

/// Longest time an in-flight claim pass step takes after the claim gate closes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ClaimPassBound(Duration);

impl ClaimPassBound {
    /// Derives the claim pass stop bound from `claim_budget` and `work_bound`
    /// (one `beat_interval` on the worker parent pool). Pure.
    pub(crate) fn of_worker(claim_budget: NonZeroUsize, work_bound: Duration) -> Self {
        let statements = claim_budget.get().div_ceil(MAX_CLAIM_STEP_ROWS);
        Self(statements_bound(statements, work_bound))
    }

    #[cfg(test)]
    pub(crate) const fn of_length(length: Duration) -> Self {
        Self(length)
    }

    pub(crate) const fn get(self) -> Duration {
        self.0
    }
}

fn statements_bound(statements: usize, work_bound: Duration) -> Duration {
    work_bound
        .saturating_add(WORST_END_AFTER_DEADLINE)
        .saturating_mul(u32::try_from(statements).unwrap_or(u32::MAX))
}

/// Bound on returning remaining claimed (`state = 2`) queue entries owned by a
/// stopping worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct OwnClaimsRelease {
    batch_rows: NonZeroU32,
    statements: NonZeroU32,
    bound: Duration,
}

impl OwnClaimsRelease {
    pub(crate) fn of_worker(claim_budget: NonZeroUsize, work_bound: Duration) -> Self {
        let rows = claim_budget.get().saturating_add(1);
        let batch = rows.min(OWN_CLAIMS_RELEASE_BATCH_LIMIT);
        let statements = rows.div_ceil(batch);
        Self {
            batch_rows: NonZeroU32::new(u32::try_from(batch).unwrap_or(u32::MAX))
                .unwrap_or(NonZeroU32::MIN),
            statements: NonZeroU32::new(u32::try_from(statements).unwrap_or(u32::MAX))
                .unwrap_or(NonZeroU32::MIN),
            bound: statements_bound(statements, work_bound),
        }
    }

    pub(crate) const fn batch_rows(&self) -> NonZeroU32 {
        self.batch_rows
    }

    pub(crate) const fn statements(&self) -> NonZeroU32 {
        self.statements
    }

    pub(crate) const fn bound(&self) -> Duration {
        self.bound
    }
}

/// Bound for flushing in-flight outcome/end writes after child processes stop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct OutcomeWriteDrain(Duration);

impl OutcomeWriteDrain {
    /// One statement deadline plus [`WORST_END_AFTER_DEADLINE`]. Pure.
    pub(crate) fn of_statement_bound(statement_bound: Duration) -> Self {
        Self(statement_bound.saturating_add(WORST_END_AFTER_DEADLINE))
    }

    #[cfg(test)]
    pub(crate) const fn of_length(length: Duration) -> Self {
        Self(length)
    }

    pub(crate) const fn get(self) -> Duration {
        self.0
    }
}

/// Bound for joining the dedicated beat writer and monotonic watchdog OS
/// threads after cancellation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct LivenessStopBound(Duration);

impl LivenessStopBound {
    pub(crate) fn of_work_bound(work_bound: Duration) -> Self {
        Self(
            DEFAULT_WATCH_INTERVAL
                .saturating_add(work_bound)
                .saturating_add(WORST_END_AFTER_DEADLINE),
        )
    }

    pub(crate) const fn get(self) -> Duration {
        self.0
    }
}

/// Claim-side stop bounds for one worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct StopClaims {
    pub(crate) claim_pass: ClaimPassBound,
    pub(crate) own_claims: OwnClaimsRelease,
}

impl StopClaims {
    pub(crate) fn of_worker(claim_budget: NonZeroUsize, work_bound: Duration) -> Self {
        Self {
            claim_pass: ClaimPassBound::of_worker(claim_budget, work_bound),
            own_claims: OwnClaimsRelease::of_worker(claim_budget, work_bound),
        }
    }
}

/// Complete graceful shutdown bounds of one worker process.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct StopBounds {
    claims: StopClaims,
    shutdown_wait_limit: Duration,
    child_kill_wait: Duration,
    outcome_write_drain: OutcomeWriteDrain,
    liveness_stop: LivenessStopBound,
    worker_stop: Duration,
}

impl StopBounds {
    /// Derives graceful shutdown bounds from `claim_budget` and `recovery`. Pure.
    pub(crate) fn from_recovery_config(
        claim_budget: NonZeroUsize,
        recovery: &RecoveryConfig,
    ) -> Self {
        let beat_interval = Duration::from_millis(recovery.beat_interval_ms);
        let shutdown_wait_limit = Duration::from_millis(recovery.shutdown_wait_limit_ms);
        Self::of_worker(
            StopClaims::of_worker(claim_budget, beat_interval),
            shutdown_wait_limit,
            CHILD_KILL_WAIT,
            OutcomeWriteDrain::of_statement_bound(beat_interval),
            LivenessStopBound::of_work_bound(beat_interval),
        )
    }

    /// Computes total stop bound by summing each sequential shutdown step. Pure.
    pub(crate) const fn of_worker(
        claims: StopClaims,
        shutdown_wait_limit: Duration,
        child_kill_wait: Duration,
        outcome_write_drain: OutcomeWriteDrain,
        liveness_stop: LivenessStopBound,
    ) -> Self {
        let worker_stop = claims
            .claim_pass
            .get()
            .saturating_add(shutdown_wait_limit)
            .saturating_add(child_kill_wait)
            .saturating_add(outcome_write_drain.get())
            .saturating_add(claims.own_claims.bound())
            .saturating_add(liveness_stop.get());
        Self {
            claims,
            shutdown_wait_limit,
            child_kill_wait,
            outcome_write_drain,
            liveness_stop,
            worker_stop,
        }
    }

    pub(crate) const fn claim_pass(&self) -> ClaimPassBound {
        self.claims.claim_pass
    }

    pub(crate) const fn own_claims(&self) -> OwnClaimsRelease {
        self.claims.own_claims
    }

    pub(crate) const fn shutdown_wait_limit(&self) -> Duration {
        self.shutdown_wait_limit
    }

    pub(crate) const fn child_kill_wait(&self) -> Duration {
        self.child_kill_wait
    }

    pub(crate) const fn outcome_write_drain(&self) -> OutcomeWriteDrain {
        self.outcome_write_drain
    }

    pub(crate) const fn liveness_stop(&self) -> LivenessStopBound {
        self.liveness_stop
    }

    pub(crate) const fn worker_stop(&self) -> Duration {
        self.worker_stop
    }

    /// Boot log line advising the process supervisor stop grace period. Pure.
    pub(crate) fn boot_line(&self) -> String {
        format!(
            "the worker stop ends within {:.2}s (claim pass {:.0}s, shutdown_wait_limit {:.0}s, \
             child_kill_wait {:.0}s, outcome write drain {:.0}s, release of claimed rows {:.0}s, \
             liveness threads {:.2}s): give the process supervisor a stop grace of at least {:.0}s",
            self.worker_stop.as_secs_f64(),
            self.claims.claim_pass.get().as_secs_f64(),
            self.shutdown_wait_limit.as_secs_f64(),
            self.child_kill_wait.as_secs_f64(),
            self.outcome_write_drain.get().as_secs_f64(),
            self.claims.own_claims.bound().as_secs_f64(),
            self.liveness_stop.get().as_secs_f64(),
            self.worker_stop.as_secs_f64().ceil(),
        )
    }
}
