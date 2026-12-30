//! What the worker does with the claimed wake-ups whose begin the database refused.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use super::{GiveBackEnd, WorkerCoordinator};
use crate::worker::claim_pass::{RefusedStatement, RefusedWakeUp, WakeUpClaimPassOutcome};
use crate::worker::locked_runs::WakeUpClaim;
use perennial_core_store::workflow_engine::quarantine::render_quarantine_detail;
use perennial_core_store::workflow_engine::refused_wake_up::{
    count_refused_wake_up, CountedRefusal,
};

impl WorkerCoordinator {
    /// Settles the refused wake-ups of `pass`.
    ///
    /// When the pass began another wake-up, the begin works, and the cause belongs to the
    /// run that it refuses: the refusal counts in the crash count of the run, with every other
    /// failed wake-up, and quarantines the run at the limit ([`count_refused_wake_up`]). When
    /// the pass began none, the cause can be one that meets every run. Nothing is counted
    /// then, and the claim is given back, or kept for its next try
    /// ([`Self::give_back_or_keep`]). Its delay grows with each time in a row, as for a run
    /// that another session holds. Each refused begin is in the metric, and the uncounted ones are in one log
    /// line. A refused release says nothing of the begin, and is never counted.
    ///
    /// The price: a refused run that is alone in each of its passes comes back until a
    /// wake-up begins beside it. The limit: a cause that refuses every run of one workflow
    /// quarantines them while wake-ups of other workflows begin in the same passes. A
    /// resume starts a quarantined run again.
    pub(super) async fn settle_refused_wake_ups(&self, pass: &WakeUpClaimPassOutcome) {
        let crash_limit = match pass.ready_to_dispatch.is_empty() {
            true => None,
            false => self.wake_up_policy.map(|policy| policy.wake_up_crash_limit),
        };
        let mut uncounted: BTreeMap<&str, usize> = BTreeMap::new();
        for refused in &pass.refused {
            let delay = self
                .locked_runs
                .delay_of(refused.claimed.workflow_run_id, Instant::now());
            let counted = match (refused.refused, crash_limit) {
                (RefusedStatement::Begin, limit) => {
                    self.held_ends
                        .telemetry()
                        .wake_up_begin_refused(&refused.sqlstate);
                    match limit {
                        Some(limit) => self.count_refused(refused, limit, delay).await,
                        None => false,
                    }
                }
                (RefusedStatement::Release, _) => false,
            };
            if !counted {
                *uncounted.entry(&refused.sqlstate).or_default() += 1;
                let claim = WakeUpClaim {
                    run: refused.claimed.workflow_run_id,
                    claim_generation: refused.claimed.claim_generation,
                };
                let _end: GiveBackEnd = self.give_back_or_keep(claim, delay).await;
            }
        }
        if !pass.refused.is_empty() {
            self.poke_owed_notices();
        }
        log_uncounted(self.worker_id, &uncounted);
    }

    /// Counts `refused`, and logs what came of it. `false`: nothing was written, which is
    /// logged, and the claim is to give back.
    async fn count_refused(&self, refused: &RefusedWakeUp, limit: i16, delay: Duration) -> bool {
        let (run, generation) = (
            refused.claimed.workflow_run_id,
            refused.claimed.claim_generation,
        );
        let cause = render_quarantine_detail(&refused.detail);
        let counted = count_refused_wake_up(
            &self.main_pool,
            self.log,
            self.worker_id,
            &refused.claimed,
            &refused.detail,
            limit,
            delay,
        )
        .await;
        match counted {
            Ok(CountedRefusal::WaitsAgain { failed_wake_ups }) => tracing::error!(
                workflow_run_id = %run,
                wake_up_generation = generation,
                failed_wake_ups,
                crash_limit = limit,
                "the wake-up of workflow run {run} does not begin: {cause}; the run has \
                 {failed_wake_ups} failed wake-up(s) in a row, and {limit} quarantine it; it is due \
                 again in {delay:?}"
            ),
            Ok(CountedRefusal::AtTheLimit(written)) => {
                self.locked_runs.began(run);
                tracing::error!(
                    workflow_run_id = %run,
                    wake_up_generation = generation,
                    crash_limit = limit,
                    "the wake-up of workflow run {run} does not begin: {cause}; that is \
                     the last of {limit} failed wake-up(s) in a row, and the quarantine of the run \
                     answered {written:?}"
                );
            }
            Ok(CountedRefusal::LostClaim) => tracing::warn!(
                workflow_run_id = %run,
                wake_up_generation = generation,
                "the wake-up of workflow run {run} did not begin ({cause}), and this worker does \
                 not hold its claim any more"
            ),
            Err(error) => {
                tracing::error!(
                    workflow_run_id = %run,
                    wake_up_generation = generation,
                    %error,
                    "the wake-up of workflow run {run} does not begin: {cause}; the count of the \
                     refused begin was not written ({error})"
                );
                return false;
            }
        }
        true
    }
}

/// Logs the refused wake-ups of one pass that were not counted, one line for the pass: each
/// SQLSTATE and its wake-ups.
fn log_uncounted(worker_id: i32, uncounted: &BTreeMap<&str, usize>) {
    if uncounted.is_empty() {
        return;
    }
    let wake_ups: usize = uncounted.values().sum();
    let by_state = uncounted
        .iter()
        .map(|(state, wake_ups)| format!("{state}: {wake_ups}"))
        .collect::<Vec<_>>()
        .join(", ");
    tracing::warn!(
        worker_id,
        wake_ups,
        by_state = by_state.as_str(),
        "the database refused {wake_ups} claimed wake-up(s) ({by_state}); each waits \
         again after a delay that grows, with nothing counted"
    );
}

#[cfg(test)]
mod tests;
