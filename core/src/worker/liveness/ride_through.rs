//! The outage ride-through of one worker: its held results budget, its
//! liveness regain bound and the span after which a peer judges it gone,
//! resolved from the app's declared outage tolerance, the profile's override
//! and the recovery config.
//!
//! Terms (`T`, `I`, `W`, `E`, `R`, `O`, `RB`):
//! - `T`: the declared outage duration; zero for [`OutageTolerance::None`].
//! - `I`: `runner_heartbeat_interval_ms`.
//! - `W`: the fail-closed window, half of `running_stale_threshold_ms`.
//! - `E`: the worst end of a statement after its deadline, the cancel
//!   request bound plus the cancel grace ([`CANCELLED_WRITE_END`]).
//! - `R`: the heartbeat retry wait, `min(BEAT_RETRY_MAX_DELAY, I)`.
//! - `O`: the regain overhead, one probe interval, two session connect
//!   bounds, the longest reconnect wait and one lock statement bound.
//! - `RB = T + O`: the regain bound of the worker.
//!
//! With `fail_stale_running` on, `RB` must not exceed `W`, so the declared
//! `T` is at most `min(max(0, W - I - E - R), W - O)`. A config outside that
//! bound is refused with the minimum, never clamped.

use std::time::Duration;

use crate::broker::child_writes::CANCELLED_WRITE_END;
use crate::core::config::{
    HeldResultsBudgetOverride, OutageLimit, OutageTolerance, RecoveryConfig, RecoveryConfigError,
    ResolvedHeldResults,
};
use crate::db::{SESSION_LOCK_RECONNECT_LIMIT, SESSION_LOCK_STATEMENT_BOUND};
use crate::worker::liveness::{LIVENESS_PROBE_INTERVAL, OWNER_GONE_MARGIN};
use crate::worker::runner_beats::{fail_closed_window, BEAT_RETRY_MAX_DELAY};

/// Session connect attempts that one regain can spend: one to a dead host
/// in flight, one that succeeds.
const SESSION_CONNECTS_PER_REGAIN: u32 = 2;

/// How one worker rides through a database outage. Resolved once, before
/// the worker starts; frozen after.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RideThrough {
    outage: OutageTolerance,
    held_results: ResolvedHeldResults,
    regain_bound: Duration,
    owner_gone_span: Duration,
}

impl RideThrough {
    /// The declared tolerance of the app.
    pub const fn outage(&self) -> OutageTolerance {
        self.outage
    }

    /// The held results budget of this worker.
    pub const fn held_results(&self) -> ResolvedHeldResults {
        self.held_results
    }

    /// `RB`: the longest this worker runs a task without a confirmed hold of
    /// its liveness lock.
    pub const fn regain_bound(&self) -> Duration {
        self.regain_bound
    }

    /// `RB` plus [`OWNER_GONE_MARGIN`]: the least time between the two
    /// reaper reads that judge this worker gone.
    pub const fn owner_gone_span(&self) -> Duration {
        self.owner_gone_span
    }

    /// The ride-through of a worker of the profile `profile_name`.
    ///
    /// Pure. `session_connect_bound` is the bound of one connection attempt
    /// to the session URL, connect timeout times host count
    /// ([`crate::db::ConnectPlan::attempt_bound`]).
    ///
    /// Checks, in this order:
    /// - a profile budget with [`OutageTolerance::None`] is refused,
    ///   whatever `fail_stale_running` says;
    /// - with `fail_stale_running` on: the window against the regain
    ///   overhead, then the declared duration against its maximum. With it
    ///   off, `RB` has no effect on tasks and the duration is not capped.
    ///
    /// Errors: [`RecoveryConfigError::HeldResultsBudgetWithoutTolerance`],
    /// [`RecoveryConfigError::WindowBelowRegainFloor`],
    /// [`RecoveryConfigError::OutageToleranceAboveMaximum`]. No state
    /// changes.
    pub fn resolve(
        outage: OutageTolerance,
        profile_budget: HeldResultsBudgetOverride,
        profile_name: &str,
        recovery: &RecoveryConfig,
        session_connect_bound: Duration,
    ) -> Result<Self, RecoveryConfigError> {
        let held_results = resolve_held_results(outage, profile_budget, profile_name)?;
        let overhead = regain_overhead(session_connect_bound);
        match recovery.fail_stale_running {
            true => check_against_window(outage, recovery, overhead)?,
            false => {}
        }
        let regain_bound = outage.outage().saturating_add(overhead);
        Ok(Self {
            outage,
            held_results,
            regain_bound,
            owner_gone_span: regain_bound.saturating_add(OWNER_GONE_MARGIN),
        })
    }
}

/// `O`: the regain overhead for a session connect bound. Pure.
fn regain_overhead(session_connect_bound: Duration) -> Duration {
    LIVENESS_PROBE_INTERVAL
        .saturating_add(session_connect_bound.saturating_mul(SESSION_CONNECTS_PER_REGAIN))
        .saturating_add(SESSION_LOCK_RECONNECT_LIMIT)
        .saturating_add(SESSION_LOCK_STATEMENT_BOUND)
}

/// The held results of the worker: the table of the app value against the
/// profile override. Pure.
fn resolve_held_results(
    outage: OutageTolerance,
    profile_budget: HeldResultsBudgetOverride,
    profile_name: &str,
) -> Result<ResolvedHeldResults, RecoveryConfigError> {
    match (outage, profile_budget) {
        (OutageTolerance::None, HeldResultsBudgetOverride::NoOverride) => {
            Ok(ResolvedHeldResults::NotHeld)
        }
        (OutageTolerance::None, HeldResultsBudgetOverride::Budget { .. }) => {
            Err(RecoveryConfigError::HeldResultsBudgetWithoutTolerance {
                profile: profile_name.to_owned(),
            })
        }
        (
            OutageTolerance::Tolerate {
                held_results_budget,
                ..
            },
            HeldResultsBudgetOverride::NoOverride,
        ) => Ok(ResolvedHeldResults::Budget(held_results_budget)),
        (OutageTolerance::Tolerate { .. }, HeldResultsBudgetOverride::Budget { bytes }) => {
            Ok(ResolvedHeldResults::Budget(bytes))
        }
    }
}

/// With `fail_stale_running` on: `W >= O`, and the declared duration within
/// `T_max`. Pure.
fn check_against_window(
    outage: OutageTolerance,
    recovery: &RecoveryConfig,
    overhead: Duration,
) -> Result<(), RecoveryConfigError> {
    let window = fail_closed_window(Duration::from_millis(recovery.running_stale_threshold_ms));
    if window < overhead {
        return Err(RecoveryConfigError::WindowBelowRegainFloor {
            window,
            regain_overhead: overhead,
        });
    }
    match outage {
        OutageTolerance::None => Ok(()),
        OutageTolerance::Tolerate { duration, .. } => {
            let (maximum, limit) = outage_maximum(recovery, window, overhead);
            match duration.get() > maximum {
                true => Err(RecoveryConfigError::OutageToleranceAboveMaximum {
                    declared: duration.get(),
                    maximum,
                    limit,
                }),
                false => Ok(()),
            }
        }
    }
}

/// `T_max = min(max(0, W - I - E - R), W - O)` and the term that sets it.
/// Requires `W >= O`. Pure.
fn outage_maximum(
    recovery: &RecoveryConfig,
    window: Duration,
    overhead: Duration,
) -> (Duration, OutageLimit) {
    let interval = Duration::from_millis(recovery.runner_heartbeat_interval_ms);
    let retry_wait = BEAT_RETRY_MAX_DELAY.min(interval);
    let beat_room = window
        .saturating_sub(interval)
        .saturating_sub(CANCELLED_WRITE_END)
        .saturating_sub(retry_wait);
    let regain_room = window.saturating_sub(overhead);
    match beat_room <= regain_room {
        true => (beat_room, OutageLimit::BeatWindow),
        false => (regain_room, OutageLimit::RegainWithinWindow),
    }
}

#[cfg(test)]
mod tests;
