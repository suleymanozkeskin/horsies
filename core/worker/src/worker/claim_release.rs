//! What the release of a claim came to, and the one log line that says it.
//!
//! The worker releases the claim of an attempt that it does not begin, or that
//! no child took. A part of the worker that logs before the release says that
//! the worker releases the claim. Only the answer says what came of it:
//! [`log_claim_release`] logs it, one line for each release.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use uuid::Uuid;

use crate::worker::executor::slots::{AttemptLog, Settlement, WrittenEnd};
use perennial_core_store::broker::claims::ReleaseAttemptOutcome;

/// What the release of the claim of one attempt came to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClaimRelease {
    /// The attempt waits again.
    Released,
    /// Another claim holds the attempt, or none: the claim was lost before its
    /// release.
    ClaimLost,
    /// The task run has no attempt any more: it ended.
    TaskRunGone,
    /// A stop request holds the attempt, so it is not released. The worker sent
    /// its end, with the stopper's cause, which settled as `end`.
    StopRequested { end: Settlement },
    /// The claim holds the attempt in a state that the release does not take:
    /// begun for the release of an attempt that did not begin, or not begun for
    /// the release of a body that returned at a drain.
    OtherState,
    /// No send wrote the release.
    NotWritten(ReleaseNotWritten),
}

/// A release that no send wrote.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReleaseNotWritten {
    /// Why the worker does not send it again.
    pub end_of_sends: EndOfSends,
    /// The last failure, as text.
    pub cause: String,
    /// How many times it was sent.
    pub sends: u32,
}

/// Why the worker does not send a release again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EndOfSends {
    /// The database refused it, and no send can clear the cause.
    RefusedForGood,
    /// No send got a reply for the self-stop bound `T_self`: the worker stops
    /// by the liveness rule.
    HeldForSelfStop,
    /// The held end store could not keep it for a resend: the worker stops by
    /// the liveness rule.
    StoreAtBound,
}

impl ClaimRelease {
    /// What `answer` says, the answer of the release of an attempt that did not
    /// begin ([`perennial_core_store::broker::claims::release_attempt`]). Pure.
    pub fn of_unbegun(answer: ReleaseAttemptOutcome) -> Self {
        match answer {
            ReleaseAttemptOutcome::Released => Self::Released,
            ReleaseAttemptOutcome::LostClaim => Self::ClaimLost,
            ReleaseAttemptOutcome::TaskAbsent => Self::TaskRunGone,
            ReleaseAttemptOutcome::SourceStateConflict => Self::OtherState,
        }
    }

    /// How the claim settled by the release
    /// ([`crate::worker::held_claims::HeldClaim::settled_as`]). Pure.
    pub fn settlement(&self) -> Settlement {
        match self {
            Self::Released => Settlement::Written(WrittenEnd::ClaimReleased),
            Self::ClaimLost | Self::TaskRunGone => Settlement::NotHeld,
            Self::StopRequested { end } => *end,
            Self::OtherState => Settlement::LeftToRecovery,
            Self::NotWritten(not_written) => match not_written.end_of_sends {
                EndOfSends::RefusedForGood => Settlement::WriteFailed,
                EndOfSends::HeldForSelfStop => Settlement::LeftToRecovery,
                EndOfSends::StoreAtBound => Settlement::HeldEndsAtBound,
            },
        }
    }
}

/// Logs what the release `release` of the claim of the attempt `log` of
/// `task_run_id` came to ([`release_text`]): an error for a release that no
/// send wrote and for an attempt in a state that the worker does not expect,
/// an information for every other answer.
pub(crate) fn log_claim_release(task_run_id: Uuid, log: AttemptLog, release: &ClaimRelease) {
    let text = release_text(task_run_id, release);
    match release {
        ClaimRelease::NotWritten(not_written) => tracing::error!(
            task_run_id = %task_run_id,
            attempt = log.attempt.get(),
            workflow_run_id = log.step.run_field(),
            step_seq = log.step.seq_field(),
            trace_id = log.trace_id.log_field(),
            sends = not_written.sends,
            cause = not_written.cause.as_str(),
            "{text}"
        ),
        ClaimRelease::OtherState => tracing::error!(
            task_run_id = %task_run_id,
            attempt = log.attempt.get(),
            workflow_run_id = log.step.run_field(),
            step_seq = log.step.seq_field(),
            trace_id = log.trace_id.log_field(),
            "{text}"
        ),
        ClaimRelease::Released
        | ClaimRelease::ClaimLost
        | ClaimRelease::TaskRunGone
        | ClaimRelease::StopRequested { .. } => tracing::info!(
            task_run_id = %task_run_id,
            attempt = log.attempt.get(),
            workflow_run_id = log.step.run_field(),
            step_seq = log.step.seq_field(),
            trace_id = log.trace_id.log_field(),
            "{text}"
        ),
    }
}

/// What the release `release` of the claim of `task_run_id` came to, as the
/// message of its log line: one text for each answer. Pure.
fn release_text(task_run_id: Uuid, release: &ClaimRelease) -> String {
    match release {
        ClaimRelease::Released => format!("the claim of task run {task_run_id} is released"),
        ClaimRelease::ClaimLost => {
            format!("the claim of task run {task_run_id} was lost already, so nothing was released")
        }
        ClaimRelease::TaskRunGone => {
            format!("task run {task_run_id} is gone, so nothing was released")
        }
        ClaimRelease::StopRequested { end } => format!(
            "a stop request holds task run {task_run_id}, so its claim is not released; {}",
            end_of_a_stop(*end)
        ),
        ClaimRelease::OtherState => format!(
            "the claim of task run {task_run_id} is not released: its attempt is in a state that \
             the release does not take"
        ),
        ClaimRelease::NotWritten(not_written) => format!(
            "the release of the claim of task run {task_run_id} was not written ({}); {}",
            not_written.cause,
            match not_written.end_of_sends {
                EndOfSends::RefusedForGood => "no send can clear it",
                EndOfSends::HeldForSelfStop | EndOfSends::StoreAtBound => "the worker stops",
            }
        ),
    }
}

/// What came of the end that a stop request owed and that settled as `end`.
/// Pure.
fn end_of_a_stop(end: Settlement) -> &'static str {
    match end {
        Settlement::Written(_) | Settlement::RecordedByCancel => "the worker wrote its end",
        Settlement::NotHeld => "it ended already",
        Settlement::LeftToRecovery
        | Settlement::EndWriteSpanEnded(_)
        | Settlement::EndBatcherClosed(_)
        | Settlement::HeldEndsAtBound
        | Settlement::WriteFailed => "its end was not written",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use perennial_core_model::core::logged_step::LoggedStep;
    use perennial_core_store::test_support::LogCapture;

    const RUN: Uuid = Uuid::from_u128(7);
    const WORKFLOW_RUN: Uuid = Uuid::from_u128(8);

    /// The level and the message of the one line that `release` logs. The line
    /// names the task run, the attempt and the workflow run.
    fn logged(release: &ClaimRelease) -> (tracing::Level, String) {
        let capture = LogCapture::new();
        let _default = capture.set_default();
        let attempt = AttemptLog::of_columns(2, LoggedStep::of_claim(Some(WORKFLOW_RUN)), None);
        log_claim_release(RUN, attempt, release);
        let events = capture.events();
        assert_eq!(events.len(), 1, "{events:?}");
        let run_text = RUN.to_string();
        assert_eq!(events[0].field("task_run_id"), Some(run_text.as_str()));
        assert_eq!(events[0].field("attempt"), Some("2"));
        let flow_text = WORKFLOW_RUN.to_string();
        assert_eq!(events[0].field("workflow_run_id"), Some(flow_text.as_str()));
        (events[0].level, events[0].message.clone())
    }

    fn not_written(end_of_sends: EndOfSends) -> ClaimRelease {
        ClaimRelease::NotWritten(ReleaseNotWritten {
            end_of_sends,
            cause: "the connection is closed".to_owned(),
            sends: 3,
        })
    }

    #[test]
    fn a_released_claim_is_logged_as_released() {
        assert_eq!(
            logged(&ClaimRelease::Released),
            (
                tracing::Level::INFO,
                format!("the claim of task run {RUN} is released")
            )
        );
    }

    #[test]
    fn a_claim_that_was_lost_is_not_logged_as_released() {
        assert_eq!(
            logged(&ClaimRelease::ClaimLost),
            (
                tracing::Level::INFO,
                format!("the claim of task run {RUN} was lost already, so nothing was released")
            )
        );
    }

    #[test]
    fn the_claim_of_a_task_run_that_is_gone_is_not_logged_as_released() {
        assert_eq!(
            logged(&ClaimRelease::TaskRunGone),
            (
                tracing::Level::INFO,
                format!("task run {RUN} is gone, so nothing was released")
            )
        );
    }

    /// The line of a stop request also says what came of the end that the
    /// worker owed.
    #[test]
    fn a_claim_that_a_stop_request_holds_is_logged_with_its_end() {
        for (end, came_to) in [
            (Settlement::RecordedByCancel, "the worker wrote its end"),
            (Settlement::NotHeld, "it ended already"),
            (Settlement::WriteFailed, "its end was not written"),
        ] {
            assert_eq!(
                logged(&ClaimRelease::StopRequested { end }),
                (
                    tracing::Level::INFO,
                    format!(
                        "a stop request holds task run {RUN}, so its claim is not released; \
                         {came_to}"
                    )
                )
            );
        }
    }

    #[test]
    fn a_claim_in_another_state_is_an_error_line() {
        assert_eq!(
            logged(&ClaimRelease::OtherState),
            (
                tracing::Level::ERROR,
                format!(
                    "the claim of task run {RUN} is not released: its attempt is in a state that \
                     the release does not take"
                )
            )
        );
    }

    #[test]
    fn a_release_that_was_not_written_is_an_error_line_with_its_cause() {
        for (end_of_sends, follows) in [
            (EndOfSends::RefusedForGood, "no send can clear it"),
            (EndOfSends::HeldForSelfStop, "the worker stops"),
            (EndOfSends::StoreAtBound, "the worker stops"),
        ] {
            assert_eq!(
                logged(&not_written(end_of_sends)),
                (
                    tracing::Level::ERROR,
                    format!(
                        "the release of the claim of task run {RUN} was not written (the \
                         connection is closed); {follows}"
                    )
                )
            );
        }
    }

    /// A claim is settled when its release was written or found nothing to
    /// release; every other answer leaves the row to recovery.
    #[test]
    fn each_answer_settles_the_claim_as_its_row_was_left() {
        for (release, settlement) in [
            (
                ClaimRelease::of_unbegun(ReleaseAttemptOutcome::Released),
                Settlement::Written(WrittenEnd::ClaimReleased),
            ),
            (
                ClaimRelease::of_unbegun(ReleaseAttemptOutcome::LostClaim),
                Settlement::NotHeld,
            ),
            (
                ClaimRelease::of_unbegun(ReleaseAttemptOutcome::TaskAbsent),
                Settlement::NotHeld,
            ),
            (
                ClaimRelease::of_unbegun(ReleaseAttemptOutcome::SourceStateConflict),
                Settlement::LeftToRecovery,
            ),
            (
                ClaimRelease::StopRequested {
                    end: Settlement::RecordedByCancel,
                },
                Settlement::RecordedByCancel,
            ),
            (
                not_written(EndOfSends::RefusedForGood),
                Settlement::WriteFailed,
            ),
            (
                not_written(EndOfSends::HeldForSelfStop),
                Settlement::LeftToRecovery,
            ),
            (
                not_written(EndOfSends::StoreAtBound),
                Settlement::HeldEndsAtBound,
            ),
        ] {
            assert_eq!(release.settlement(), settlement, "{release:?}");
        }
    }
}
