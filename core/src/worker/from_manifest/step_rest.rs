//! What the claim turns of one claim step left in the routes of the worker
//! ([`StepRest`]): whether more due entries can wait, which another step at
//! once claims, and the first later due times, until which the claim loop
//! waits. No notice comes at a due time: the notice of a retry, of a delayed
//! send or of a sleeping run goes out when its entry is written.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeMap;

use tokio::time::Instant;

use crate::broker::claims::{LeftInRoutes, NextDue};
use crate::worker::doorbells::RungBudgets;
use crate::worker::executor::slots::ExecutionMode;

/// What one claim step left in the routes of the worker.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct StepRest {
    due_now: DueNow,
    unread: UnreadRoutes,
    /// The first later due time of all routes that the step read.
    first_later: Option<Instant>,
    /// The first later due time of the attempts that each budget serves.
    later_attempts: BTreeMap<ExecutionMode, Instant>,
}

/// Whether due entries can wait in the routes after a claim step.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum DueNow {
    /// Each turn claimed every due entry that it could lock.
    #[default]
    NoneLeft,
    /// A turn ended before it saw the end of the due entries.
    MoreCanWait,
}

/// Whether the step left routes that it did not read: the budget had no free
/// seat, no permit was free, a turn failed, or the claim gate was closed.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum UnreadRoutes {
    #[default]
    None,
    Some,
}

/// What the claim loop does after a claim step.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum AfterStep {
    /// Claim again at once: the step claimed, and more due entries can wait.
    ClaimAgain,
    /// Wait for work, no longer than until the first later due time.
    WaitForWork(StepRest),
}

impl StepRest {
    /// The rest of a step that ran no claim turn, because the claim gate was
    /// closed.
    pub(super) fn of_closed_gate() -> Self {
        let mut rest = Self::default();
        rest.note(LeftInRoutes::NotRead);
        rest
    }

    /// Notes what a claim turn over wake-up routes left, or a claim turn of
    /// attempts ahead of the free seats, which serves every budget.
    pub(super) fn note(&mut self, left: LeftInRoutes) {
        let _later: Option<Instant> = self.note_left(left);
    }

    /// Notes what a claim turn over the task routes of `budget` left.
    pub(super) fn note_attempts_of(&mut self, budget: ExecutionMode, left: LeftInRoutes) {
        if let Some(due_at) = self.note_left(left) {
            let _earlier_turn: Option<Instant> = self.later_attempts.insert(budget, due_at);
        }
    }

    /// What the claim loop does after the step, which took `claimed` entries
    /// from the due ones: begun, kept, parked or ended. A step that took none
    /// waits, also when more due entries can wait: each claim that it gave back
    /// comes back with a notice or at a later due time.
    pub(super) fn after_claiming(self, claimed: usize) -> AfterStep {
        match (claimed, self.due_now) {
            (1.., DueNow::MoreCanWait) => AfterStep::ClaimAgain,
            (0, DueNow::MoreCanWait) | (_, DueNow::NoneLeft) => AfterStep::WaitForWork(self),
        }
    }

    /// Whether due entries can wait for a seat: a turn saw no end of them, or a
    /// budget read none. Every entry that became due after the step rang, or its
    /// due time is known. Pure.
    pub(super) const fn needs_a_seat(&self) -> bool {
        matches!(self.due_now, DueNow::MoreCanWait) || matches!(self.unread, UnreadRoutes::Some)
    }

    /// The end of a wait for work that takes no longer than `poll_at`: the
    /// first later due time, when it comes before. Pure.
    pub(super) fn wait_end(&self, poll_at: Instant) -> Instant {
        self.first_later
            .map_or(poll_at, |due_at| due_at.min(poll_at))
    }

    /// Notes in `rung` each budget whose attempts have a due time that came by
    /// `now`: an attempt of that budget waits to be claimed, as at a doorbell.
    pub(super) fn ring_those_due_by(&self, now: Instant, rung: &mut RungBudgets) {
        for (&budget, &due_at) in &self.later_attempts {
            if due_at <= now {
                rung.note_attempt_of(budget);
            }
        }
    }

    /// Notes `left` and gives its later due time.
    fn note_left(&mut self, left: LeftInRoutes) -> Option<Instant> {
        match left {
            LeftInRoutes::MoreCanBeDue => {
                self.due_now = DueNow::MoreCanWait;
                None
            }
            LeftInRoutes::NoneDue(NextDue::At(due_at)) => {
                let first = self.first_later.map_or(due_at, |first| first.min(due_at));
                self.first_later = Some(first);
                Some(due_at)
            }
            LeftInRoutes::NoneDue(NextDue::NoneWaits) => None,
            LeftInRoutes::NotRead => {
                self.unread = UnreadRoutes::Some;
                None
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    const POLL: Duration = Duration::from_secs(5);

    fn due_in(base: Instant, seconds: u64) -> LeftInRoutes {
        LeftInRoutes::NoneDue(NextDue::At(base + Duration::from_secs(seconds)))
    }

    #[test]
    fn the_wait_ends_at_the_first_later_due_time_of_the_step() {
        let base = Instant::now();
        let mut rest = StepRest::default();
        rest.note(due_in(base, 3));
        rest.note_attempts_of(ExecutionMode::Isolated, due_in(base, 1));
        rest.note_attempts_of(ExecutionMode::SharedAsync, due_in(base, 2));

        assert_eq!(rest.wait_end(base + POLL), base + Duration::from_secs(1));
    }

    #[test]
    fn the_wait_ends_at_the_poll_when_no_due_time_comes_before_it() {
        let base = Instant::now();
        let mut rest = StepRest::default();
        rest.note(LeftInRoutes::MoreCanBeDue);
        rest.note(LeftInRoutes::NotRead);
        rest.note(LeftInRoutes::NoneDue(NextDue::NoneWaits));
        assert_eq!(rest.wait_end(base + POLL), base + POLL);

        rest.note(due_in(base, 60));
        assert_eq!(rest.wait_end(base + POLL), base + POLL);
    }

    #[test]
    fn a_due_time_that_came_rings_for_the_attempts_of_its_budget_alone() {
        let base = Instant::now();
        let mut rest = StepRest::default();
        rest.note(due_in(base, 1));
        rest.note_attempts_of(ExecutionMode::Isolated, due_in(base, 1));
        rest.note_attempts_of(ExecutionMode::SharedAsync, due_in(base, 2));

        let mut rung = RungBudgets::default();
        rest.ring_those_due_by(base + Duration::from_secs(1), &mut rung);

        assert!(rung.rang(ExecutionMode::Isolated));
        assert!(!rung.rang(ExecutionMode::SharedAsync));
        assert!(!rung.rang(ExecutionMode::SharedThread));
    }

    #[test]
    fn a_freed_seat_has_work_only_when_the_step_did_not_see_the_end_of_the_due_entries() {
        let base = Instant::now();
        let needs_a_seat = |turns: &[LeftInRoutes]| {
            let mut rest = StepRest::default();
            for left in turns {
                rest.note(*left);
            }
            rest.needs_a_seat()
        };
        let no_later = LeftInRoutes::NoneDue(NextDue::NoneWaits);
        assert!(!needs_a_seat(&[no_later, due_in(base, 1)]));
        assert!(needs_a_seat(&[no_later, LeftInRoutes::MoreCanBeDue]));
        assert!(needs_a_seat(&[no_later, LeftInRoutes::NotRead]));
        assert!(StepRest::of_closed_gate().needs_a_seat());
    }

    #[test]
    fn a_step_is_followed_at_once_only_when_it_claimed_and_a_turn_saw_no_end_of_the_due_entries() {
        let base = Instant::now();
        let rest_of = |turns: &[LeftInRoutes]| {
            let mut rest = StepRest::default();
            for left in turns {
                rest.note(*left);
            }
            rest
        };
        let full = [LeftInRoutes::MoreCanBeDue, due_in(base, 1)];
        assert_eq!(rest_of(&full).after_claiming(3), AfterStep::ClaimAgain);
        assert_eq!(
            rest_of(&full).after_claiming(0),
            AfterStep::WaitForWork(rest_of(&full)),
            "every claim of the turn was dropped"
        );
        let drained = [LeftInRoutes::NotRead, due_in(base, 1)];
        assert_eq!(
            rest_of(&drained).after_claiming(3),
            AfterStep::WaitForWork(rest_of(&drained)),
            "no due entry was left"
        );
    }
}
