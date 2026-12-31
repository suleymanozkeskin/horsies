//! The walk back of the fresh-process rule: the seat ends before a claimed
//! attempt or wake-up, newest first, over the worker losses.
//!
//! A worker loss (seat end 10, the code of the reaper) gives no verdict on
//! the child process of the attempt or wake-up that it ended, whether its
//! body started or not, so it never settles a fresh-process confirmation
//! (seat end 16). The first seat end that is not 10 decides. One rule for
//! task attempts (their superseded attempt rows) and wake-ups (their
//! records).
//!
//! - Inputs: the seat ends that one primary-key range read gave, newest
//!   first, at most [`FRESH_RULE_PROBE_DEPTH`]; whether older rows remain.
//! - Outcome: [`FreshRuleWalk`].
//! - Effects: none; the module reads and writes nothing.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use perennial_core_model::catalog::SeatEndCode;

/// The most superseded attempt rows or wake-up records that the probe of the
/// fresh-process rule reads for one claimed attempt or wake-up. It bounds
/// the rows that one claim reads. A longer chain of worker losses means that
/// many workers were lost in a row with the run, each after at least the
/// worker liveness bound; the walk then fails closed, which costs one boot of
/// a fresh isolated child and never weakens the rule.
pub const FRESH_RULE_PROBE_DEPTH: i16 = 8;

/// What the walk back over the seat ends before a claimed attempt or
/// wake-up found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum FreshRuleWalk {
    /// The newest seat end that is not a worker loss.
    Decided { seat_end: SeatEndCode },
    /// Every row before ended with a worker loss, and no older row remains.
    OnlyWorkerLosses,
    /// The probe read [`FRESH_RULE_PROBE_DEPTH`] rows, all worker losses,
    /// and older rows may remain: the rule fails closed.
    BoundReached,
}

/// Whether rows older than the rows that the probe read remain.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum OlderRows {
    NoneLeft,
    MayRemain,
}

/// The walk back over `seat_ends`, the rows that the probe read, newest
/// first, with `older` past the oldest of them. Pure.
pub(super) fn walk_back(seat_ends: &[SeatEndCode], older: OlderRows) -> FreshRuleWalk {
    match seat_ends
        .iter()
        .find(|seat_end| **seat_end != SeatEndCode::WorkerLost)
    {
        Some(seat_end) => FreshRuleWalk::Decided {
            seat_end: *seat_end,
        },
        None => match older {
            OlderRows::NoneLeft => FreshRuleWalk::OnlyWorkerLosses,
            OlderRows::MayRemain => FreshRuleWalk::BoundReached,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LOST: SeatEndCode = SeatEndCode::WorkerLost;
    const REUSED: SeatEndCode = SeatEndCode::LostInReusedChildProcess;

    #[test]
    fn the_first_seat_end_that_is_not_a_worker_loss_decides() {
        assert_eq!(
            walk_back(&[LOST, LOST, REUSED], OlderRows::MayRemain),
            FreshRuleWalk::Decided { seat_end: REUSED }
        );
        assert_eq!(
            walk_back(
                &[LOST, SeatEndCode::CrashedAloneInFreshChildProcess, REUSED],
                OlderRows::NoneLeft
            ),
            FreshRuleWalk::Decided {
                seat_end: SeatEndCode::CrashedAloneInFreshChildProcess
            }
        );
        assert_eq!(
            walk_back(&[REUSED], OlderRows::NoneLeft),
            FreshRuleWalk::Decided { seat_end: REUSED }
        );
    }

    #[test]
    fn only_worker_losses_with_no_older_row_give_no_verdict() {
        assert_eq!(
            walk_back(&[LOST, LOST], OlderRows::NoneLeft),
            FreshRuleWalk::OnlyWorkerLosses
        );
    }

    #[test]
    fn only_worker_losses_with_older_rows_left_reach_the_bound() {
        let full = [LOST; FRESH_RULE_PROBE_DEPTH as usize];
        assert_eq!(
            walk_back(&full, OlderRows::MayRemain),
            FreshRuleWalk::BoundReached
        );
    }
}
