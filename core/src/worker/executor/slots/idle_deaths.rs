//! The children of one slot that die before they did any work.
//!
//! Such a child boots, so no failed boot counts it, and the slot would boot the
//! next one at once and for ever. One death is an accident. From the second in a
//! row on, each death counts as a failed boot: the slot waits before the next
//! boot, and the pools fail after the last counted attempt, by the restart rules
//! of the boot ([`BootCounts`]).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::board::PoolBoard;
use super::booting::{after_failed_boot, AfterFailedBoot};
use super::replacement::ChildLeave;
use crate::worker::executor::supervisor::{BootCounts, BootFailure, BootFailureCause, ChildExit};
use perennial_core_telemetry::telemetry::labels::ReplaceReason;

/// The deaths in a row of one slot. It lives as long as the slot task.
#[derive(Debug, Default)]
pub(super) struct IdleDeaths {
    in_a_row: u32,
    counts: BootCounts,
    /// The last death, when it counts as a failed boot and the slot did not
    /// wait for it yet.
    failed_boot: Option<BootFailure>,
}

/// What a child did before it left its slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ChildLife {
    /// It took an attempt or a wake-up.
    TookWork,
    TookNothing,
}

impl IdleDeaths {
    /// Notes that a child of the slot left for `leave`, with the exit `exit`,
    /// after `life`. A child that took work starts the count again.
    pub(super) fn child_left(&mut self, life: ChildLife, leave: ChildLeave, exit: ChildExit) {
        match (life, is_own_death(leave)) {
            (ChildLife::TookWork, _) => *self = Self::default(),
            (ChildLife::TookNothing, false) => {}
            (ChildLife::TookNothing, true) => {
                self.in_a_row = self.in_a_row.saturating_add(1);
                if self.in_a_row > 1 {
                    let cause = BootFailureCause::DiedAgainWhileIdle { exit };
                    self.failed_boot = Some(BootFailure::new(cause, &exit.to_string()));
                }
            }
        }
    }

    /// Waits before the next boot of slot `index`, when the last death counts as
    /// a failed boot.
    pub(super) async fn before_next_boot(
        &mut self,
        board: &PoolBoard,
        index: usize,
    ) -> AfterFailedBoot {
        match self.failed_boot.take() {
            None => AfterFailedBoot::BootAgain,
            Some(failure) => after_failed_boot(board, index, &mut self.counts, failure).await,
        }
    }
}

/// Whether the child ended for a cause of its own, and not by a decision of the
/// worker. Pure.
fn is_own_death(leave: ChildLeave) -> bool {
    let reason = match leave {
        ChildLeave::For(reason) => reason,
        ChildLeave::AtPoolStop | ChildLeave::NoWorkWaits => return false,
    };
    match reason {
        ReplaceReason::ChildDied
        | ReplaceReason::ChannelLost
        | ReplaceReason::ProtocolViolation
        | ReplaceReason::MemoryLimit
        | ReplaceReason::CoreStopped => true,
        ReplaceReason::ProtocolMismatch
        | ReplaceReason::KilledByParent
        | ReplaceReason::SlotDefect
        | ReplaceReason::SpawnerStopped
        | ReplaceReason::TaskCount
        | ReplaceReason::SecondCancel
        | ReplaceReason::LoopBlocked
        | ReplaceReason::LeftoverWork
        | ReplaceReason::AtDeadline
        | ReplaceReason::ClaimLost
        | ReplaceReason::FreshChild
        | ReplaceReason::DrainTimeReached
        | ReplaceReason::WakeUpStuck => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::worker::executor::supervisor::ReapedExit;

    const DIED: ChildLeave = ChildLeave::For(ReplaceReason::ChildDied);
    const EXIT: ChildExit = ChildExit::Reaped(ReapedExit::ExitedWith(9));

    fn counts_as_failed_boot(deaths: &IdleDeaths) -> bool {
        deaths.failed_boot.is_some()
    }

    #[test]
    fn the_second_death_in_a_row_counts_as_a_failed_boot() {
        let mut deaths = IdleDeaths::default();
        deaths.child_left(ChildLife::TookNothing, DIED, EXIT);
        assert!(!counts_as_failed_boot(&deaths));
        deaths.child_left(ChildLife::TookNothing, DIED, EXIT);
        let failure = deaths.failed_boot.expect("a failed boot");
        assert_eq!(
            failure.cause,
            BootFailureCause::DiedAgainWhileIdle { exit: EXIT }
        );
    }

    #[test]
    fn a_child_that_took_work_starts_the_count_again() {
        let mut deaths = IdleDeaths::default();
        deaths.child_left(ChildLife::TookNothing, DIED, EXIT);
        deaths.child_left(ChildLife::TookWork, DIED, EXIT);
        deaths.child_left(ChildLife::TookNothing, DIED, EXIT);
        assert!(!counts_as_failed_boot(&deaths));
    }

    #[test]
    fn a_child_that_the_worker_ended_is_no_death() {
        let mut deaths = IdleDeaths::default();
        for leave in [
            ChildLeave::NoWorkWaits,
            ChildLeave::For(ReplaceReason::FreshChild),
            ChildLeave::For(ReplaceReason::KilledByParent),
        ] {
            deaths.child_left(ChildLife::TookNothing, leave, EXIT);
            assert_eq!(deaths.in_a_row, 0, "{leave:?}");
        }
    }
}
