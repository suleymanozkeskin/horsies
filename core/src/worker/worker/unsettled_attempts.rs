//! The begun entries of the claims that this worker lost sight of: a claim
//! whose hold dropped with no end and no release written
//! ([`crate::worker::held_claims`]). No other actor ends a begun entry of a
//! live worker, so the recovery turn of the worker ends each one as lost with
//! its worker, as the reaper ends the begun entries of a dead worker: the same
//! end, code and retry rule. It is not released, because its body may have
//! started.
//!
//! An entry is ended only after the death span of the worker passed since its
//! hold dropped: the wait after which the reaper takes that a body of a lost
//! worker ended. An attempt that waits for its dispatch, runs, or has an end
//! or a release in write is held.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::HashSet;
use std::time::Instant;

use uuid::Uuid;

use super::{WorkerCoordinator, WorkerCoordinatorError};
use crate::worker::held_claims::ClaimKey;
use crate::worker::recovery::{
    read_begun_attempts_of_runs, DeadWorkerBegunAttempt, DeadWorkerEntryReleaser,
};
use perennial_core_model::core::logged_step::LoggedStep;

impl WorkerCoordinator {
    /// Ends the begun entries of the claims that are unsettled for the death
    /// span at `now` (module doc), and forgets the claims that have no begun
    /// entry of this worker any more. Takes at most the entries of one step of
    /// the reaper, the longest unsettled first; the next turn takes the
    /// others. Gives how many it ended. Sends no statement when no claim is
    /// unsettled for so long.
    ///
    /// Errors: the read or the end batch failed
    /// ([`WorkerCoordinatorError::Broker`]); the claims stay unsettled, and
    /// the next turn reads them again.
    pub async fn end_unsettled_attempts(
        &self,
        now: Instant,
    ) -> Result<u64, WorkerCoordinatorError> {
        let at_most =
            usize::try_from(self.reaper_options.reap.max_entries_per_step).unwrap_or(usize::MAX);
        let unsettled = self
            .held_claims
            .unsettled_for(self.owner_death_span, now, at_most);
        if unsettled.is_empty() {
            return Ok(0);
        }
        let runs: Vec<Uuid> = unsettled.iter().map(|(run, _)| *run).collect();
        let claims: HashSet<ClaimKey> = unsettled.into_iter().collect();
        let begun: Vec<DeadWorkerBegunAttempt> =
            read_begun_attempts_of_runs(&self.main_pool, self.log, self.worker_id, &runs)
                .await?
                .into_iter()
                .filter(|entry| claims.contains(&(entry.task_run_id, entry.claim_generation)))
                .collect();
        let still_begun: HashSet<ClaimKey> = begun
            .iter()
            .map(|entry| (entry.task_run_id, entry.claim_generation))
            .collect();
        let gone: Vec<ClaimKey> = claims.difference(&still_begun).copied().collect();
        self.held_claims.forget_unsettled(&gone);
        if begun.is_empty() {
            return Ok(0);
        }
        for entry in &begun {
            let step = LoggedStep::of_claim(entry.workflow_run_id);
            tracing::error!(
                task_run_id = %entry.task_run_id,
                attempt = i64::from(entry.attempt),
                workflow_run_id = step.run_field(),
                step_seq = step.seq_field(),
                attempt_claim_generation = entry.claim_generation,
                "the worker began an attempt of task run {} and lost sight of it; it sends the \
                 end of the attempt as lost with its worker",
                entry.task_run_id
            );
        }
        let ended = self
            .releaser
            .release_begun_attempts(&self.main_pool, self.log, self.worker_id, &begun)
            .await?;
        Ok(ended)
    }
}
