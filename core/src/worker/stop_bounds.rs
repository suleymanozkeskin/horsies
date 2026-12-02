//! The bounds of the worker stop: the outcome write drain, the lock release
//! bound and the worker stop bound, derived once from the profile and the
//! recovery config.
//!
//! The stop runs in this order (`Worker::serve`):
//! 1. The claim loop ends. A claim pass that runs when the stop is asked
//!    ends after the step it is in ([`ClaimPassBound`]); its claimed rows
//!    are not dispatched.
//! 2. The pools stop: the running tasks get the `drain_timeout` of the
//!    profile, then a slot still running gets two kill waits
//!    ([`POOL_STOP_AFTER_DRAIN_DEADLINE`]). Every end is read by then.
//! 3. The outcome write drain ([`OutcomeWriteDrain`]) waits for the end
//!    writes. Each end write stops by itself: a held end at the end of its
//!    span, an end that is not held after its one send within `I`, and the
//!    last send of either ends by its end plus `E`. The drain is the longest
//!    of these, so it cuts no end write. A write still running after it is
//!    cancelled; a cancelled write whose end was not settled is a defect of
//!    this bound.
//! 4. The finalize batcher closes within
//!    [`FINALIZE_BATCH_CLOSE_TIMEOUT`] (`E`).
//! 5. The rows still CLAIMED by the worker go back to their queue
//!    ([`OwnClaimsRelease`]): the rows of a cut claim pass, of a claim
//!    whose commit was unknown and that committed by then, and of a release
//!    that failed. A claim statement whose cancel did not reach the server
//!    can commit after this release (core statements carry no server
//!    `statement_timeout`): its rows wait for their claim lease
//!    (`claim_lease_ms` after the claim, 60 s by default), after which any
//!    claim pass takes them again; owner-gone recovery and the claimer-beat
//!    requeue are the backups.
//! 6. The steps up to the release of the liveness lock
//!    ([`STOP_STEPS_AFTER_BATCHER_CLOSE`]).
//! 7. The spawner thread reaps every child ([`SPAWNER_STOP_WAIT`]).
//!
//! The lock release bound covers steps 1 to 6: the worker writes it into its
//! liveness row at each take, and the drain wait of a release line advance
//! reads it there. The worker stop bound covers steps 1 to 7: a process
//! supervisor that gives the worker a shorter stop grace kills it with
//! held ends, which then go to stale recovery.

use std::time::Duration;

use std::num::{NonZeroU32, NonZeroUsize};

use crate::broker::claims::MAX_RELEASED_CLAIMS;
use crate::broker::stale_recovery::{RecoveryBatch, RECOVERY_BATCH_LIMIT};
use crate::broker::workflow_claim_settle::MAX_SETTLED_CLAIMS;
use crate::core::config::ResolvedHeldResults;
use crate::db::{SESSION_LOCK_STATEMENT_BOUND, WORST_END_AFTER_DEADLINE};
use crate::worker::end_write_span::{HeldSpan, SingleSendSpan};
use crate::worker::executor::handler_child::HandlerChildBounds;
use crate::worker::executor::slots::pool::POOL_STOP_AFTER_DRAIN_DEADLINE;
use crate::worker::executor::supervisor::CHILD_KILL_WAIT;
use crate::worker::finalize_batch::FINALIZE_BATCH_CLOSE_TIMEOUT;
use crate::worker::liveness::WATCH_INTERVAL as LIVENESS_WATCH_INTERVAL;
use crate::worker::runner_beats::WATCH_INTERVAL as BEAT_WATCH_INTERVAL;
use crate::worker::worker::SPAWNER_STOP_WAIT;

#[cfg(test)]
mod tests;

/// `K`: the steps of the stop after the batcher close until the liveness
/// lock is free, each at its own bound:
/// - the stop of the handler child: its stop flush, its stop exit and two
///   kill waits ([`HandlerChildBounds::stop_bound`]), 72 s;
/// - the join of the runner heartbeat watchdog, one watch interval;
/// - the join of the liveness watchdog, one watch interval;
/// - the stop of the liveness lock holder: the stop cancels it and waits at
///   most [`SESSION_LOCK_STATEMENT_BOUND`] for it to end, a probe in flight
///   included (`LivenessLock::stop`).
///
/// 72 s + 0.25 s + 0.25 s + 5 s = 77.5 s.
pub(crate) const STOP_STEPS_AFTER_BATCHER_CLOSE: Duration = HandlerChildBounds::WORKER
    .stop_bound(CHILD_KILL_WAIT)
    .saturating_add(BEAT_WATCH_INTERVAL)
    .saturating_add(LIVENESS_WATCH_INTERVAL)
    .saturating_add(SESSION_LOCK_STATEMENT_BOUND);

/// The longest time a claim pass that runs when the stop is asked takes to
/// end. The pass reads the stop after each step and runs no later step
/// (`claim_for_dispatch`), so only the step in flight ends. It is the bound
/// of the longest database step of a pass, so the `/livez` turn of the claim
/// loop allows it before each step
/// (`crate::worker::claim_pass::EndpointStepTurn`). Built only by
/// [`ClaimPassBound::of_worker`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ClaimPassBound(Duration);

impl ClaimPassBound {
    /// The bound of a claim pass of a worker whose claim budget is
    /// `claim_budget` (`B`) and whose units of parent work have the deadline
    /// `work_bound` (one runner heartbeat interval on the worker pool). Pure.
    ///
    /// The longest step is one statement for a pass of up to 1,000 rows: the
    /// claim, the start count, the settle of the claimed workflow tasks (one
    /// statement per [`MAX_SETTLED_CLAIMS`] rows) or the return of the rows
    /// of another class (one statement per [`MAX_RELEASED_CLAIMS`] rows). A
    /// pass claims at most `B` rows. Each statement ends by its deadline
    /// plus `E` ([`WORST_END_AFTER_DEADLINE`]), a reply in the cancel grace
    /// included.
    pub(crate) fn of_worker(claim_budget: NonZeroUsize, work_bound: Duration) -> ClaimPassBound {
        let statements = claim_budget
            .get()
            .div_ceil(MAX_SETTLED_CLAIMS)
            .max(claim_budget.get().div_ceil(MAX_RELEASED_CLAIMS));
        ClaimPassBound(statements_bound(statements, work_bound))
    }

    /// A claim pass bound of `length`, for the tests of the stop.
    #[cfg(test)]
    pub(crate) const fn of_length(length: Duration) -> ClaimPassBound {
        ClaimPassBound(length)
    }

    /// The length of the bound.
    pub(crate) const fn get(self) -> Duration {
        self.0
    }
}

/// `statements` statements one after the other, each within `work_bound`
/// plus `E`. Pure.
fn statements_bound(statements: usize, work_bound: Duration) -> Duration {
    work_bound
        .saturating_add(WORST_END_AFTER_DEADLINE)
        .saturating_mul(u32::try_from(statements).unwrap_or(u32::MAX))
}

/// The release of the rows still CLAIMED by the worker at its stop: up to
/// `statements` requeue statements of `batch` rows each, each within the
/// deadline of a unit of parent work plus `E`. Built only by
/// [`OwnClaimsRelease::of_worker`].
///
/// The worker holds at most its claim budget `B` of claimed rows, so the
/// statements of `batch` = `min(B + 1, 10,000)` rows reach a short batch,
/// the sign that no row is left, within `ceil((B + 1) / batch)` statements:
/// one for a budget below 10,000.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct OwnClaimsRelease {
    batch: RecoveryBatch,
    statements: NonZeroU32,
    bound: Duration,
}

impl OwnClaimsRelease {
    /// The release of a worker whose claim budget is `claim_budget` and
    /// whose units of parent work have the deadline `work_bound`. Pure.
    pub(crate) fn of_worker(claim_budget: NonZeroUsize, work_bound: Duration) -> OwnClaimsRelease {
        let rows = claim_budget.get().saturating_add(1);
        let limit = usize::try_from(RECOVERY_BATCH_LIMIT).unwrap_or(usize::MAX);
        let batch_rows = rows.min(limit);
        let Some(batch) = RecoveryBatch::new(i32::try_from(batch_rows).unwrap_or(i32::MAX)) else {
            unreachable!("1 to the recovery batch limit is a recovery batch")
        };
        let statements = rows.div_ceil(batch_rows);
        OwnClaimsRelease {
            batch,
            statements: NonZeroU32::new(u32::try_from(statements).unwrap_or(u32::MAX))
                .unwrap_or(NonZeroU32::MIN),
            bound: statements_bound(statements, work_bound),
        }
    }

    /// The rows of one requeue statement.
    pub(crate) const fn batch(&self) -> RecoveryBatch {
        self.batch
    }

    /// The most requeue statements of the release.
    pub(crate) const fn statements(&self) -> NonZeroU32 {
        self.statements
    }

    /// The longest time of the release.
    pub(crate) const fn bound(&self) -> Duration {
        self.bound
    }
}

/// The end writes of one worker that the stop waits for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct EndWriteBounds {
    /// Whether the worker holds ends: with no held results budget, every end
    /// gets one send.
    pub(crate) held_results: ResolvedHeldResults,
    /// `min(RB, F)`: the span of a held end, from its read.
    pub(crate) held_span: HeldSpan,
    /// `I`: the end-write deadline of a send with no span cut (the
    /// statement bound of the finalize batcher).
    pub(crate) statement_bound: Duration,
    /// `min(I, F)`: the span of the one send of an end that is not held,
    /// from its read. A plain success that waits in the queue of the
    /// finalize batcher past it is answered as not sent.
    pub(crate) single_send_span: SingleSendSpan,
}

/// How long the worker stop waits for the end writes after the pools
/// stopped: the longest end-write bound of the worker plus `E`. Built only
/// by [`OutcomeWriteDrain::of_end_writes`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct OutcomeWriteDrain(Duration);

impl OutcomeWriteDrain {
    /// The drain of a worker whose end writes have `bounds`: the longer of
    /// the held span and `I`, plus `E` ([`WORST_END_AFTER_DEADLINE`]); `I`
    /// plus `E` for a worker with no held results budget, which holds no
    /// end. Pure.
    ///
    /// Every end was read when the pools stopped, so each end write ends
    /// within this time after the drain starts: the sends of a held end stop
    /// at the end of its span, the one send of an end that is not held
    /// starts and ends within its span of at most `I`, and the last
    /// statement of either ends by its deadline, never past that span, plus
    /// `E`.
    pub(crate) fn of_end_writes(bounds: EndWriteBounds) -> OutcomeWriteDrain {
        let longest = match bounds.held_results {
            ResolvedHeldResults::NotHeld => bounds.statement_bound,
            ResolvedHeldResults::Budget(_) => bounds.held_span.get().max(bounds.statement_bound),
        };
        OutcomeWriteDrain(longest.saturating_add(WORST_END_AFTER_DEADLINE))
    }

    /// A drain of `length`, for the tests of the stop.
    #[cfg(test)]
    pub(crate) const fn of_length(length: Duration) -> OutcomeWriteDrain {
        OutcomeWriteDrain(length)
    }

    /// The length of the drain.
    pub(crate) const fn get(self) -> Duration {
        self.0
    }
}

/// The claim work of a worker that its stop bounds: the rest of a claim
/// pass, and the release of the rows still claimed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct StopClaims {
    pub(crate) claim_pass: ClaimPassBound,
    pub(crate) own_claims: OwnClaimsRelease,
}

impl StopClaims {
    /// The claim work of a worker whose claim budget is `claim_budget` and
    /// whose units of parent work have the deadline `work_bound`. Pure.
    pub(crate) fn of_worker(claim_budget: NonZeroUsize, work_bound: Duration) -> StopClaims {
        StopClaims {
            claim_pass: ClaimPassBound::of_worker(claim_budget, work_bound),
            own_claims: OwnClaimsRelease::of_worker(claim_budget, work_bound),
        }
    }
}

/// The lock release bound of a worker whose claim work is `claims`, whose
/// pools drain for `drain_timeout` and whose outcome writes drain for
/// `drain`: the longest time from its stop until its liveness lock is free.
/// The rest of a claim pass, the drain of the running tasks and the wait
/// for a slot past it ([`POOL_STOP_AFTER_DRAIN_DEADLINE`]), the outcome
/// write drain, the batcher close ([`FINALIZE_BATCH_CLOSE_TIMEOUT`]), the
/// release of the rows still claimed and the steps after it
/// ([`STOP_STEPS_AFTER_BATCHER_CLOSE`]), in the order of the stop. Pure.
pub(crate) const fn lock_release_bound(
    claims: StopClaims,
    drain_timeout: Duration,
    drain: OutcomeWriteDrain,
) -> Duration {
    claims
        .claim_pass
        .get()
        .saturating_add(drain_timeout)
        .saturating_add(POOL_STOP_AFTER_DRAIN_DEADLINE)
        .saturating_add(drain.get())
        .saturating_add(FINALIZE_BATCH_CLOSE_TIMEOUT)
        .saturating_add(claims.own_claims.bound())
        .saturating_add(STOP_STEPS_AFTER_BATCHER_CLOSE)
}

/// The worker stop bound of a worker whose lock release bound is
/// `lock_release_bound`: that bound, then the reap of every child by the
/// spawner thread ([`SPAWNER_STOP_WAIT`]). The stop grace of the process
/// supervisor must be at least this. Pure.
pub(crate) const fn worker_stop_bound(lock_release_bound: Duration) -> Duration {
    lock_release_bound.saturating_add(SPAWNER_STOP_WAIT)
}

/// The bounds of the stop of one worker. Built once at the start, by
/// [`StopBounds::of_worker`]; frozen after.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct StopBounds {
    claims: StopClaims,
    drain_timeout: Duration,
    outcome_write_drain: OutcomeWriteDrain,
    lock_release: Duration,
    worker_stop: Duration,
}

impl StopBounds {
    /// The bounds of a worker whose claim work is `claims`, whose profile
    /// drains for `drain_timeout` and whose end writes have `end_writes`.
    /// Pure.
    pub(crate) fn of_worker(
        claims: StopClaims,
        drain_timeout: Duration,
        end_writes: EndWriteBounds,
    ) -> StopBounds {
        let outcome_write_drain = OutcomeWriteDrain::of_end_writes(end_writes);
        let lock_release = lock_release_bound(claims, drain_timeout, outcome_write_drain);
        StopBounds {
            claims,
            drain_timeout,
            outcome_write_drain,
            lock_release,
            worker_stop: worker_stop_bound(lock_release),
        }
    }

    pub(crate) const fn own_claims(&self) -> OwnClaimsRelease {
        self.claims.own_claims
    }

    pub(crate) const fn outcome_write_drain(&self) -> OutcomeWriteDrain {
        self.outcome_write_drain
    }

    pub(crate) const fn lock_release(&self) -> Duration {
        self.lock_release
    }

    pub(crate) const fn worker_stop(&self) -> Duration {
        self.worker_stop
    }

    /// The boot log line of these bounds. Pure.
    pub(crate) fn boot_line(&self) -> String {
        format!(
            "the worker stop ends within {:.2}s (claim pass {:.0}s, drain_timeout {:.0}s, \
             slots past the drain timeout {:.0}s, outcome write drain {:.0}s, finalize batcher close {:.0}s, release of claimed rows \
             {:.0}s, liveness lock release by {:.2}s, children reaped within {:.0}s more): give \
             the process supervisor a stop grace of at least {:.0}s, or a stop kills the worker \
             with its held ends, which stale recovery then ends",
            self.worker_stop.as_secs_f64(),
            self.claims.claim_pass.get().as_secs_f64(),
            self.drain_timeout.as_secs_f64(),
            POOL_STOP_AFTER_DRAIN_DEADLINE.as_secs_f64(),
            self.outcome_write_drain.get().as_secs_f64(),
            FINALIZE_BATCH_CLOSE_TIMEOUT.as_secs_f64(),
            self.claims.own_claims.bound().as_secs_f64(),
            self.lock_release.as_secs_f64(),
            SPAWNER_STOP_WAIT.as_secs_f64(),
            self.worker_stop.as_secs_f64().ceil(),
        )
    }
}
