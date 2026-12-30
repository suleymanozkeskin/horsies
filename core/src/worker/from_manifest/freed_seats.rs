//! The seats that the settle tasks of a worker give back ([`FreedSeats`]), and
//! what each end left of its run in the queues ([`LeftOfRun`]). The claim loop
//! claims for a freed seat when a claim can find work for it: the last claims
//! left due entries, or passed over an entry of a run that the worker held.
//! They also carry the two rings between the claim loop and the seat filler
//! ([`super::seat_filler`]): attempts wait in the buffer, and a claim has room.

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

use crate::worker::executor::slots::{Settlement, WrittenEnd};
use perennial_core_durable::host::running_body::wake_up_report::WakeUpEndedFrame;
use perennial_core_model::catalog::SeatEndCode;

/// What an end left of its run in the queues.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum LeftOfRun {
    /// No entry: the run is over.
    Nothing,
    /// An entry of the attempt can be due. A claim of this worker passes over the
    /// runs that the worker holds, and no notice comes when the worker forgets a
    /// run.
    MaybeADueAttempt,
    /// An entry of the next wake-up can be due, passed over in the same way.
    MaybeADueWakeUp,
}

/// Whether the ends since the last look left an entry of one kind that can be due.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum LeftEntry {
    None,
    MaybeDue,
}

/// What the ends since the last look left in the queues.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct LeftEntries {
    pub(super) attempts: LeftEntry,
    pub(super) wake_ups: LeftEntry,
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
            | Settlement::WriteFailed => Self::MaybeADueAttempt,
        }
    }

    /// What the end of a wake-up left that its child committed as `frame` says.
    /// Every end but the end of the run can arm the next wake-up. Pure.
    pub(super) fn of_wake_up(frame: &WakeUpEndedFrame) -> Self {
        match SeatEndCode::from_db_code(frame.ended_how) {
            Some(SeatEndCode::WorkflowRunEnded) => Self::Nothing,
            Some(_) | None => Self::MaybeADueWakeUp,
        }
    }
}

/// The seats that the settle tasks gave back since the claim loop looked last.
#[derive(Debug, Default)]
pub(super) struct FreedSeats {
    freed: Notify,
    /// Rung for the seat filler: an attempt waits in the buffer, places came back,
    /// or an end was written, which can open the claim gate.
    filler: Notify,
    /// Rung for the claim loop: a place is open, or the buffer has room again.
    room: Notify,
    /// Whether an end left an entry of an attempt that can be due.
    attempt_left: AtomicBool,
    /// Whether an end left an entry of a wake-up that can be due.
    wake_up_left: AtomicBool,
}

impl FreedSeats {
    /// Wakes the claim loop for one freed seat, whose run left `left`. The caller
    /// has forgotten the run: a claim that follows does not pass over it.
    pub(super) fn give_back(&self, left: LeftOfRun) {
        match left {
            LeftOfRun::Nothing => {}
            LeftOfRun::MaybeADueAttempt => self.attempt_left.store(true, Ordering::Release),
            LeftOfRun::MaybeADueWakeUp => self.wake_up_left.store(true, Ordering::Release),
        }
        self.freed.notify_one();
        self.ring_filler();
    }

    /// Wakes the seat filler. A ring before its wait ends the wait at once.
    pub(super) fn ring_filler(&self) {
        self.filler.notify_one();
    }

    /// Waits for a ring of the seat filler. Cancel-safe.
    pub(super) async fn filler_rung(&self) {
        self.filler.notified().await;
    }

    /// Wakes the claim loop: a claim can have room now, while the ends of the runs
    /// that left it may still be in their write.
    pub(super) fn room_opened(&self) {
        self.room.notify_one();
    }

    /// Waits until a claim can have room. Cancel-safe.
    pub(super) async fn room(&self) {
        self.room.notified().await;
    }

    /// Waits for a freed seat. A seat that was given back before the wait ends
    /// it at once. Cancel-safe.
    pub(super) async fn next(&self) {
        self.freed.notified().await;
    }

    /// What the ends since the last call left of their runs.
    pub(super) fn take_left(&self) -> LeftEntries {
        LeftEntries {
            attempts: take_entry(&self.attempt_left),
            wake_ups: take_entry(&self.wake_up_left),
        }
    }
}

/// What `left` says since the last look, and clears it.
fn take_entry(left: &AtomicBool) -> LeftEntry {
    match left.swap(false, Ordering::AcqRel) {
        true => LeftEntry::MaybeDue,
        false => LeftEntry::None,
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
                LeftOfRun::MaybeADueAttempt,
                "{open:?}"
            );
        }
    }

    #[tokio::test]
    async fn a_freed_seat_wakes_a_wait_that_comes_later_and_keeps_what_was_left_until_it_is_read() {
        let seats = FreedSeats::default();
        let nothing = LeftEntries {
            attempts: LeftEntry::None,
            wake_ups: LeftEntry::None,
        };
        for (left, entries) in [
            (
                LeftOfRun::MaybeADueAttempt,
                LeftEntries {
                    attempts: LeftEntry::MaybeDue,
                    ..nothing
                },
            ),
            (
                LeftOfRun::MaybeADueWakeUp,
                LeftEntries {
                    wake_ups: LeftEntry::MaybeDue,
                    ..nothing
                },
            ),
        ] {
            seats.give_back(left);
            seats.give_back(LeftOfRun::Nothing);
            seats.next().await;
            assert_eq!(seats.take_left(), entries);
            assert_eq!(seats.take_left(), nothing);
        }
    }
}
