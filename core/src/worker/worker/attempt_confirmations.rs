//! The begin of the fresh-process confirmations of task attempts (the retry
//! of an attempt lost in a reused child, seat end 16) that the claim pass of
//! this worker claimed and did not begin. A confirmation that reached no
//! child is released as every attempt that no child took
//! ([`crate::worker::executor::slots::OutcomeWriter::release_unreached`]),
//! with no attempt row, so the code-16 row of the attempt it replaces stays
//! the rule of its next claim.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::{Duration, Instant};

use super::WorkerCoordinator;
use crate::broker::claims::{
    count_failed_begin, BeginAttemptOutcome, FailedBeginCause, RefusedForItsRow,
};
use crate::broker::enqueue_task::NoticeDrain;
use crate::broker::error::BrokerError;
use crate::worker::claim_pass::{
    begin_attempt_confirmation, AttemptConfirmation, AttemptConfirmationBegun, BeginFailure,
    DroppedClaim, DroppedClaimCause, PreparedBegunAttempt, UNHOSTED_OR_CODEC_RELEASE_DELAY,
};
use crate::worker::end_write_span::{write_held_statement, HeldEndWrite, HeldStatementWrite};
use crate::worker::executor::slots::Settlement;
use crate::worker::held_ends::EndSubject;
use crate::worker::liveness::EndPathStop;

/// What the begin of a task confirmation gave the slot that runs it.
#[derive(Debug, Clone)]
pub enum AttemptConfirmationBegin {
    /// The attempt began: it goes to its fresh child.
    Begun(Box<PreparedBegunAttempt>),
    /// A stop request had reached the attempt before its launch: its end
    /// was written (`write`), and no child runs it.
    StoppedBeforeLaunch { write: HeldEndWrite },
    /// The attempt is not due yet: the begin wrote nothing, and the claim is
    /// to release.
    NotDue,
    /// The begin began no attempt and wrote what its case owes.
    NotBegun(BeginAttemptOutcome),
}

/// Why the begin of a task confirmation gave no answer. The entry is claimed,
/// or begun when a send committed and its reply was lost.
#[derive(Debug, thiserror::Error)]
pub enum ConfirmationBeginError {
    /// A send was refused, `waited` after the first send. The claim is to
    /// release, also when the cause may clear (a lock that another session
    /// holds): the fresh child does not wait for it.
    #[error("the begin was refused after {waited:?}: {error}")]
    Refused {
        error: BrokerError,
        waited: Duration,
    },
    /// The database refused the begin for a value of the run's own row. The failed
    /// begin is counted, and the claim settled as `settlement`: the attempt waits
    /// again, or the run ended.
    #[error("{cause}")]
    CountedForItsRow {
        cause: String,
        settlement: Settlement,
    },
    /// No send gave an answer for `T_self`: the worker stops by the liveness
    /// rule, and the reaper decides the row.
    #[error("the begin gave no answer after {sends} sends; the worker stops: {stop}")]
    HeldPastSelfStop { stop: EndPathStop, sends: u32 },
    /// No send gave an answer, and the held end store could not keep the begin
    /// for a resend: the worker stops by the liveness rule, and the reaper
    /// decides the row.
    #[error("the begin was not held after {sends} sends; the worker stops: {stop}")]
    NotHeld { stop: EndPathStop, sends: u32 },
    /// A stop request had reached the attempt before its launch, and its end
    /// has no valid fence.
    #[error("the end of the attempt, which a stop request had reached, was not made: {cause}")]
    StoppedEndNotMade { cause: String },
}

impl WorkerCoordinator {
    /// Begins the claimed task confirmation `confirmation` once its fresh
    /// isolated child is ready, held and sent by the resend rule of the end
    /// path while no reply comes: after a begin that committed with a lost
    /// reply, the next send answers with the begun attempt. An attempt that a
    /// stop request reached before its launch ends stopped (seat end 20) with
    /// no child.
    ///
    /// Errors: [`ConfirmationBeginError`].
    pub async fn begin_attempt_confirmation(
        &self,
        confirmation: &AttemptConfirmation,
    ) -> Result<AttemptConfirmationBegin, ConfirmationBeginError> {
        let begun = self.send_confirmation_begin(confirmation).await?;
        confirmation.read.hold.stop_renewing();
        Ok(match begun {
            AttemptConfirmationBegun::Begun(attempt) => {
                AttemptConfirmationBegin::Begun(Box::new(attempt))
            }
            AttemptConfirmationBegun::StoppedBeforeLaunch(attempt) => {
                let write =
                    self.write_stopped_before_launch(&attempt)
                        .await
                        .map_err(|refused| ConfirmationBeginError::StoppedEndNotMade {
                            cause: refused.to_string(),
                        })?;
                AttemptConfirmationBegin::StoppedBeforeLaunch { write }
            }
            AttemptConfirmationBegun::NotDue => AttemptConfirmationBegin::NotDue,
            AttemptConfirmationBegun::NotBegun(outcome) => {
                if let Some(cause) = DroppedClaimCause::of(&outcome) {
                    self.note_dropped_claim(&DroppedClaim {
                        task_run_id: confirmation.read.claimed.task_run_id,
                        log: confirmation.read.log(),
                        cause,
                    });
                }
                AttemptConfirmationBegin::NotBegun(outcome)
            }
        })
    }

    /// Counts the begin of `confirmation`, which the database refused with `error`,
    /// as a failed one when a value of the run's own row is the cause
    /// ([`RefusedForItsRow::of`]). `None`: another cause, or the count was not
    /// written, which is logged; the claim is to release then.
    async fn count_if_of_its_row(
        &self,
        confirmation: &AttemptConfirmation,
        error: &BrokerError,
    ) -> Option<ConfirmationBeginError> {
        let cause = FailedBeginCause::Refused(RefusedForItsRow::of(error)?);
        let counted = count_failed_begin(
            &self.main_pool,
            self.log,
            &confirmation.read.claimed,
            self.worker_id,
            &cause,
            UNHOSTED_OR_CODEC_RELEASE_DELAY,
            NoticeDrain::Pump(&self.notice_pump),
        )
        .await;
        match counted {
            Ok(outcome) => Some(ConfirmationBeginError::CountedForItsRow {
                cause: cause.text(),
                settlement: outcome.settlement(),
            }),
            Err(not_written) => {
                tracing::warn!(
                    task_run_id = %confirmation.read.claimed.task_run_id,
                    error = %not_written,
                    "the count of a failed begin was not written ({not_written})"
                );
                None
            }
        }
    }

    /// Sends the begin of `confirmation` until a send is answered, by the begin
    /// or by its refusal, or the begin was held for `T_self`.
    async fn send_confirmation_begin(
        &self,
        confirmation: &AttemptConfirmation,
    ) -> Result<AttemptConfirmationBegun, ConfirmationBeginError> {
        let (pool, log, worker_id) = (&self.main_pool, self.log, self.worker_id);
        let notice_pump = &self.notice_pump;
        let subject = EndSubject::TaskRun(confirmation.read.claimed.task_run_id);
        let first_send = Instant::now();
        let sent = write_held_statement(&self.held_ends, subject, move || async move {
            let drain = NoticeDrain::Pump(notice_pump);
            match begin_attempt_confirmation(pool, log, worker_id, confirmation, drain).await {
                Ok(begun) => Ok(Ok(begun)),
                Err(error) => match BeginFailure::of(&error) {
                    BeginFailure::NoReply => Err(error),
                    BeginFailure::Refused(_) => Ok(Err(error)),
                },
            }
        })
        .await;
        match sent {
            HeldStatementWrite::Written(Ok(begun)) => Ok(begun),
            HeldStatementWrite::Written(Err(error))
            | HeldStatementWrite::Refused { error, sends: _ } => {
                match self.count_if_of_its_row(confirmation, &error).await {
                    Some(counted) => Err(counted),
                    None => Err(ConfirmationBeginError::Refused {
                        error,
                        waited: first_send.elapsed(),
                    }),
                }
            }
            HeldStatementWrite::ReachedSelfStop { stop, sends } => {
                Err(ConfirmationBeginError::HeldPastSelfStop { stop, sends })
            }
            HeldStatementWrite::StoreAtBound { stop, sends } => {
                Err(ConfirmationBeginError::NotHeld { stop, sends })
            }
        }
    }
}
