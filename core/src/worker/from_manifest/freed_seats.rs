//! The seats that the settle tasks of a worker give back ([`FreedSeats`]), and
//! what each end left of its run in the queues ([`LeftOfRun`]). The claim loop
//! claims for a freed seat when a claim can find work for it: the last claims
//! left due entries, or passed over an entry of a run that the worker held.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::atomic::{AtomicBool, Ordering};

use tokio::sync::Notify;

use crate::catalog::SeatEndCode;
use crate::worker::executor::protocol::WakeUpEndedFrame;
use crate::worker::executor::slots::{Settlement, WrittenEnd};

/// What an end left of its run in the queues.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum LeftOfRun {
    /// No entry: the run is over.
    Nothing,
    /// An entry can be due. A claim of this worker passes over the runs that the
    /// worker holds, and no notice comes when the worker forgets a run.
    MaybeADueEntry,
}

impl LeftOfRun {
    /// What the end of an attempt left, which its write settled as `settlement`.
    /// Pure.
    pub(super) const fn of_attempt(settlement: Settlement) -> Self {
        match settlement {
            Settlement::Written(WrittenEnd::Terminal(_)) | Settlement::RecordedByCancel => {
                Self::Nothing
            }
            Settlement::Written(WrittenEnd::RetryScheduled { .. } | WrittenEnd::ClaimReleased)
            | Settlement::NotHeld
            | Settlement::LeftToRecovery
            | Settlement::EndWriteSpanEnded(_)
            | Settlement::EndBatcherClosed(_)
            | Settlement::HeldEndsAtBound
            | Settlement::WriteFailed => Self::MaybeADueEntry,
        }
    }

    /// What the end of a wake-up left that its child committed as `frame` says.
    /// Every end but the end of the run can arm the next wake-up. Pure.
    pub(super) fn of_wake_up(frame: &WakeUpEndedFrame) -> Self {
        match SeatEndCode::from_db_code(frame.ended_how) {
            Some(SeatEndCode::WorkflowRunEnded) => Self::Nothing,
            Some(_) | None => Self::MaybeADueEntry,
        }
    }
}

/// The seats that the settle tasks gave back since the claim loop looked last.
#[derive(Debug, Default)]
pub(super) struct FreedSeats {
    freed: Notify,
    /// Whether an end left an entry that can be due.
    entry_left: AtomicBool,
}

impl FreedSeats {
    /// Wakes the claim loop for one freed seat, whose run left `left`. The caller
    /// has forgotten the run: a claim that follows does not pass over it.
    pub(super) fn give_back(&self, left: LeftOfRun) {
        match left {
            LeftOfRun::Nothing => {}
            LeftOfRun::MaybeADueEntry => self.entry_left.store(true, Ordering::Release),
        }
        self.freed.notify_one();
    }

    /// Waits for a freed seat. A seat that was given back before the wait ends
    /// it at once. Cancel-safe.
    pub(super) async fn next(&self) {
        self.freed.notified().await;
    }

    /// What the ends since the last call left of their runs.
    pub(super) fn take_left(&self) -> LeftOfRun {
        match self.entry_left.swap(false, Ordering::AcqRel) {
            true => LeftOfRun::MaybeADueEntry,
            false => LeftOfRun::Nothing,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::worker::executor::slots::TerminalState;

    #[test]
    fn an_end_leaves_nothing_of_its_run_only_when_the_run_is_over() {
        let terminal = Settlement::Written(WrittenEnd::Terminal(TerminalState::Completed));
        for over in [terminal, Settlement::RecordedByCancel] {
            assert_eq!(LeftOfRun::of_attempt(over), LeftOfRun::Nothing, "{over:?}");
        }
        let retry = WrittenEnd::RetryScheduled {
            retry_count: 1,
            next_retry_at: chrono::DateTime::UNIX_EPOCH,
        };
        for open in [
            Settlement::Written(retry),
            Settlement::Written(WrittenEnd::ClaimReleased),
            Settlement::NotHeld,
            Settlement::WriteFailed,
        ] {
            assert_eq!(
                LeftOfRun::of_attempt(open),
                LeftOfRun::MaybeADueEntry,
                "{open:?}"
            );
        }
    }

    #[tokio::test]
    async fn a_freed_seat_wakes_a_wait_that_comes_later_and_keeps_what_was_left_until_it_is_read() {
        let seats = FreedSeats::default();
        seats.give_back(LeftOfRun::MaybeADueEntry);
        seats.give_back(LeftOfRun::Nothing);
        seats.next().await;
        assert_eq!(seats.take_left(), LeftOfRun::MaybeADueEntry);
        assert_eq!(seats.take_left(), LeftOfRun::Nothing);
    }
}
