//! The begin and the release of the fresh-process confirmations of task
//! attempts (the retry of an attempt lost in a reused child, seat end 16)
//! that the claim pass of this worker claimed and did not begin.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::{WorkerCoordinator, WorkerCoordinatorError};
use crate::broker::claims::{release_attempt, BeginAttemptOutcome, ReleaseAttemptOutcome};
use crate::broker::enqueue_task::NoticeDrain;
use crate::worker::claim_pass::{
    begin_attempt_confirmation, AttemptConfirmation, AttemptConfirmationBegun, DroppedClaim,
    DroppedClaimCause, PreparedBegunAttempt,
};
use crate::worker::end_write_span::HeldEndWrite;

/// What the begin of a task confirmation gave the slot that runs it.
#[derive(Debug, Clone)]
pub enum AttemptConfirmationBegin {
    /// The attempt began: it goes to its fresh child.
    Begun(PreparedBegunAttempt),
    /// A stop request had reached the attempt before its launch: its end
    /// was written (`write`), and no child runs it.
    StoppedBeforeLaunch { write: HeldEndWrite },
    /// The begin began no attempt and wrote what its case owes.
    NotBegun(BeginAttemptOutcome),
}

impl WorkerCoordinator {
    /// Begins the claimed task confirmation `confirmation` once its fresh
    /// isolated child is ready; an attempt that a stop request reached
    /// before its launch ends stopped (seat end 20) with no child.
    ///
    /// Errors: the begin failed, or the fence of a stopped attempt does not
    /// build ([`WorkerCoordinatorError`]); the entry stays claimed and not
    /// begun, for its claim lease.
    pub async fn begin_attempt_confirmation(
        &self,
        confirmation: &AttemptConfirmation,
    ) -> Result<AttemptConfirmationBegin, WorkerCoordinatorError> {
        let begun = begin_attempt_confirmation(
            &self.main_pool,
            self.log,
            self.worker_id,
            confirmation,
            NoticeDrain::Pump(&self.notice_pump),
        )
        .await?;
        Ok(match begun {
            AttemptConfirmationBegun::Begun(attempt) => AttemptConfirmationBegin::Begun(attempt),
            AttemptConfirmationBegun::StoppedBeforeLaunch(attempt) => {
                let write = self.write_stopped_before_launch(&attempt).await?;
                AttemptConfirmationBegin::StoppedBeforeLaunch { write }
            }
            AttemptConfirmationBegun::NotBegun(outcome) => {
                if let Some(cause) = DroppedClaimCause::of(&outcome) {
                    self.note_dropped_claim(&DroppedClaim {
                        task_run_id: confirmation.read.claimed.task_run_id,
                        attempt: confirmation.read.claimed.attempt,
                        cause,
                    });
                }
                AttemptConfirmationBegin::NotBegun(outcome)
            }
        })
    }

    /// Releases the claim of the task confirmation `confirmation`, never
    /// begun, that reached no fresh child: the entry waits again, due at
    /// once, with no attempt used and no attempt row, so the code-16 row of
    /// the attempt it replaces stays the rule of its next claim.
    ///
    /// Errors: the release failed ([`WorkerCoordinatorError::Broker`]); the
    /// entry stays claimed by this worker until its claim lease expires.
    pub async fn release_unbegun_attempt_confirmation(
        &self,
        confirmation: &AttemptConfirmation,
    ) -> Result<ReleaseAttemptOutcome, WorkerCoordinatorError> {
        let claimed = &confirmation.read.claimed;
        let released = release_attempt(
            &self.main_pool,
            self.log,
            claimed.task_run_id,
            self.worker_id,
            claimed.claim_generation,
            None,
            NoticeDrain::Pump(&self.notice_pump),
        )
        .await?;
        Ok(released)
    }
}
