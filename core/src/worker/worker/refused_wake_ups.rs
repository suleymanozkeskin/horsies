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

use super::WorkerCoordinator;
use crate::worker::claim_pass::{RefusedStatement, RefusedWakeUp, WakeUpClaimPassOutcome};
use crate::workflow_engine::quarantine::render_quarantine_detail;
use crate::workflow_engine::refused_wake_up::{count_refused_wake_up, CountedRefusal};
use crate::workflow_engine::wake_up::give_back_unbegun_wake_up;

impl WorkerCoordinator {
    /// Settles the refused wake-ups of `pass`.
    ///
    /// When the pass began another wake-up, the begin works, and the cause belongs to the
    /// run that it refuses: the refusal counts, and `crash_limit` of them in a row
    /// quarantine the run ([`count_refused_wake_up`]). When the pass began none, the cause
    /// can be one that meets every run. Nothing is counted then, and the wake-up is given
    /// back. Its delay grows with each time in a row, as for a run that another session
    /// holds. Each refused begin is in the metric, and the uncounted ones are in one log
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
                self.give_back_refused(refused, delay).await;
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
            Ok(CountedRefusal::WaitsAgain { refused }) => tracing::error!(
                workflow_run_id = %run,
                wake_up_generation = generation,
                refused,
                crash_limit = limit,
                "the wake-up of workflow run {run} does not begin: {cause}; {refused} begins in \
                 a row were refused, and {limit} quarantine the run; it is due again in {delay:?}"
            ),
            Ok(CountedRefusal::AtTheLimit(written)) => {
                self.locked_runs.began(run);
                tracing::error!(
                    workflow_run_id = %run,
                    wake_up_generation = generation,
                    crash_limit = limit,
                    "the wake-up of workflow run {run} does not begin: {cause}; {limit} begins \
                     in a row were refused, and the quarantine of the run answered {written:?}"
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

    /// Gives the claim of `refused` back with nothing counted, due again after `delay`. When
    /// that fails, the entry can stay claimed, and the claim lease does not end it while this
    /// worker gives beats. So the next claim step reconciles the claims of the worker, which
    /// releases it.
    async fn give_back_refused(&self, refused: &RefusedWakeUp, delay: Duration) {
        let (run, generation) = (
            refused.claimed.workflow_run_id,
            refused.claimed.claim_generation,
        );
        let (pool, log, worker_id) = (&self.main_pool, self.log, self.worker_id);
        if let Err(error) =
            give_back_unbegun_wake_up(pool, log, run, worker_id, generation, delay).await
        {
            self.note_wake_up_claim_reconcile_needed();
            tracing::warn!(
                workflow_run_id = %run,
                wake_up_generation = generation,
                %error,
                "the claim of the refused wake-up of workflow run {run} was not given back \
                 ({error}); the next claim step reconciles it"
            );
        }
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
