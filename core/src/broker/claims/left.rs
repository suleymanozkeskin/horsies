//! What a claim pass left in the routes that it read: whether more due
//! entries can wait there, and when the first entry that waits for a later
//! due time becomes due. No notice comes at a due time (the notice of a
//! delayed entry goes out when the entry is written), so the claim loop of a
//! worker waits for the time that its last passes read.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use tokio::time::Instant;

/// When the first of the entries that wait for a later due time becomes due.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NextDue {
    /// At this time of the monotonic clock of this process. It is never before
    /// the due time: the database answers how long the due time is away, and
    /// that time counts from the arrival of the answer.
    At(Instant),
    /// No entry waits for a later due time.
    NoneWaits,
}

impl NextDue {
    /// The earlier one of two due times. Pure.
    pub(crate) fn earlier(self, other: Self) -> Self {
        match (self, other) {
            (Self::At(one), Self::At(two)) => Self::At(one.min(two)),
            (at @ Self::At(_), Self::NoneWaits) | (Self::NoneWaits, at) => at,
        }
    }

    /// The due time that is `seconds_away` from `answered_at`, the arrival of
    /// the answer of the database. A due time that passed since the read is
    /// `answered_at`. `None`, and a due time past the range of the clock of
    /// this process, is [`NextDue::NoneWaits`]. Pure.
    pub(crate) fn from_seconds_away(seconds_away: Option<f64>, answered_at: Instant) -> Self {
        let Some(seconds_away) = seconds_away else {
            return Self::NoneWaits;
        };
        match Duration::try_from_secs_f64(seconds_away.max(0.0)) {
            Ok(away) => answered_at
                .checked_add(away)
                .map_or(Self::NoneWaits, Self::At),
            Err(_past_the_range) => Self::NoneWaits,
        }
    }
}

/// What a claim pass left in its routes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum LeftInRoutes {
    /// More due entries can wait: the pass claimed as many entries as it may,
    /// or it claimed entries of a queue with permits, where a permit stripe
    /// that another session had locked makes a claim small.
    MoreCanBeDue,
    /// The pass claimed every due entry that it could lock.
    NoneDue(NextDue),
    /// A due entry can wait: its queue has no free permit, or another session held the entry
    /// locked. The time is the first later due time in the queues that the pass read.
    QueueWithoutPermit(NextDue),
    /// The cluster has no free permit, or the pass used the last one. So no other claim can take
    /// an entry of any queue before a permit comes back, and its return is told. The time is as
    /// for [`LeftInRoutes::QueueWithoutPermit`].
    ClusterWithoutPermit(NextDue),
    /// The pass claimed nothing for a due entry, although a permit is free: another session
    /// held the row of the permit locked, and a pass never waits for it. No notice tells when
    /// that session lets go without a use of the permit. The time is as for
    /// [`LeftInRoutes::QueueWithoutPermit`].
    FreePermitHeld(NextDue),
    /// The pass read no entry: the worker is not live, no permit is free, the
    /// pass had no seat, or the worker stops.
    #[default]
    NotRead,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_due_time_counts_from_the_answer_of_the_database() {
        let answered_at = Instant::now();
        assert_eq!(
            NextDue::from_seconds_away(Some(1.5), answered_at),
            NextDue::At(answered_at + Duration::from_millis(1_500)),
        );
    }

    #[test]
    fn a_due_time_that_passed_during_the_pass_is_due_at_the_answer() {
        let answered_at = Instant::now();
        assert_eq!(
            NextDue::from_seconds_away(Some(-0.25), answered_at),
            NextDue::At(answered_at),
        );
    }

    #[test]
    fn no_later_entry_and_a_time_past_the_clock_give_no_due_time() {
        let answered_at = Instant::now();
        for seconds_away in [None, Some(f64::INFINITY), Some(f64::MAX)] {
            assert_eq!(
                NextDue::from_seconds_away(seconds_away, answered_at),
                NextDue::NoneWaits,
                "{seconds_away:?}",
            );
        }
    }
}
