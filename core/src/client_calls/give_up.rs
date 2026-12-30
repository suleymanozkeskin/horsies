//! The bound of one app call: `give_up_after`, the pause between two tries,
//! and the record of every retry and repair.
//!
//! Inside the bound the client core retries a transient fault, repeats a lost
//! reply and makes a call again when a repeat proves that the first call did
//! not commit ([`crate::operations::repair`]). Each of these steps is one
//! [`RepairEvent`]. [`RepairCounts`] counts them; the debug log names the call
//! and the cause of each one.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use rand::RngExt;

/// The pause before the first retry of a call.
pub const RETRY_PAUSE_INITIAL: Duration = Duration::from_millis(25);

/// The longest pause between two tries. A pause never passes the time that
/// is left of `give_up_after`.
pub const RETRY_PAUSE_CEILING: Duration = Duration::from_millis(500);

/// The most doublings of the pause before the ceiling is certain to hold:
/// `25 ms << 5` is above [`RETRY_PAUSE_CEILING`]. It keeps the shift small.
const RETRY_PAUSE_DOUBLINGS_LIMIT: u32 = 5;

/// Why a length of time is no `give_up_after`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum GiveUpAfterRefused {
    /// The length has a part below a microsecond.
    #[error("give_up_after has a part below a microsecond")]
    NotWholeMicroseconds,
    /// The length in microseconds does not fit 64 bits.
    #[error("give_up_after is above {} microseconds", u64::MAX)]
    AboveMaximum,
}

/// How long the client core works on one app call before it answers with
/// what it has: whole microseconds, 0 to [`u64::MAX`]. A bound of 0 is one
/// try, with no retry and no repair.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GiveUpAfter {
    microseconds: u64,
}

impl Default for GiveUpAfter {
    fn default() -> Self {
        match Self::new(
            perennial_core_model::client_settings::defaults::CLIENT_DEFAULTS
                .call
                .give_up_after,
        ) {
            Ok(bound) => bound,
            Err(refused) => unreachable!("the default give_up_after is a whole length: {refused}"),
        }
    }
}

/// The bound that one call asks for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CallGiveUp {
    /// The call names no bound: the `give_up_after` of the app applies.
    AppDefault,
    /// The call names its own bound. It replaces the one of the app, longer
    /// or shorter.
    Own(GiveUpAfter),
}

impl CallGiveUp {
    /// The bound of the call, given `app` as the bound of the app. Pure.
    pub const fn bound_given(self, app: GiveUpAfter) -> GiveUpAfter {
        match self {
            Self::AppDefault => app,
            Self::Own(own) => own,
        }
    }
}

/// What is left of the bound of a call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimeLeft {
    /// The bound has not passed: this much is left.
    Left(Duration),
    /// The bound passed.
    Passed,
}

impl GiveUpAfter {
    /// The bound of `microseconds`.
    pub const fn from_micros(microseconds: u64) -> Self {
        Self { microseconds }
    }

    /// The bound of `length`.
    ///
    /// Errors: [`GiveUpAfterRefused`] for a length with a part below a
    /// microsecond, or above [`u64::MAX`] microseconds. Pure.
    pub fn new(length: Duration) -> Result<Self, GiveUpAfterRefused> {
        if !length.subsec_nanos().is_multiple_of(1_000) {
            return Err(GiveUpAfterRefused::NotWholeMicroseconds);
        }
        u64::try_from(length.as_micros())
            .map(Self::from_micros)
            .map_err(|_above| GiveUpAfterRefused::AboveMaximum)
    }

    /// The bound as a length of time.
    pub fn length(self) -> Duration {
        Duration::from_micros(self.microseconds)
    }

    /// The shorter of this bound and `length` (a part below a microsecond
    /// is dropped). A call with a bound of its own, shorter than
    /// `give_up_after`, keeps its own. Pure.
    pub fn shortened_to(self, length: Duration) -> Self {
        match u64::try_from(length.as_micros()) {
            Ok(microseconds) => Self {
                microseconds: self.microseconds.min(microseconds),
            },
            // A length above every bound is never shorter than this bound.
            Err(_above_every_bound) => self,
        }
    }

    /// What is left of the bound after `elapsed`. Pure.
    pub fn time_left(self, elapsed: Duration) -> TimeLeft {
        match self.length().checked_sub(elapsed) {
            Some(left) if !left.is_zero() => TimeLeft::Left(left),
            Some(_) | None => TimeLeft::Passed,
        }
    }
}

/// One retry or repair step of a call. Each is counted and logged.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RepairEvent {
    /// A fault of the database that took no effect: the same copy ran again.
    TransientRetried,
    /// A write whose reply was lost: its repeat ran, with the same run id.
    LostReplyRepeated,
    /// A call whose lost reply the same call repairs: it ran again.
    LostReplyCalledAgain,
    /// A repeat proved that the first call did not commit: the call ran
    /// again, with the same run id.
    FirstCallNotCommittedCalledAgain,
    /// The bound passed with no write possible: the call answered the
    /// transient fault.
    GaveUpNothingWritten,
    /// The bound passed with a write possible, by a try of the call or by the
    /// lost call that it repeats: the call answered `OutcomeUnknown`.
    GaveUpOutcomeUnknown,
}

impl RepairEvent {
    /// Every event, in the order of [`RepairCountsSnapshot`].
    pub const ALL: [Self; 6] = [
        Self::TransientRetried,
        Self::LostReplyRepeated,
        Self::LostReplyCalledAgain,
        Self::FirstCallNotCommittedCalledAgain,
        Self::GaveUpNothingWritten,
        Self::GaveUpOutcomeUnknown,
    ];

    /// The position of the event in [`Self::ALL`]. Pure.
    const fn position(self) -> usize {
        match self {
            Self::TransientRetried => 0,
            Self::LostReplyRepeated => 1,
            Self::LostReplyCalledAgain => 2,
            Self::FirstCallNotCommittedCalledAgain => 3,
            Self::GaveUpNothingWritten => 4,
            Self::GaveUpOutcomeUnknown => 5,
        }
    }

    /// The name of the cause, for the log line.
    pub const fn cause(self) -> &'static str {
        match self {
            Self::TransientRetried => "database fault, nothing written by this try",
            Self::LostReplyRepeated => "reply lost, the write is repeated",
            Self::LostReplyCalledAgain => "reply lost, the call runs again",
            Self::FirstCallNotCommittedCalledAgain => {
                "a repeat proved that the first call did not commit"
            }
            Self::GaveUpNothingWritten => "give_up_after passed, nothing written",
            Self::GaveUpOutcomeUnknown => "give_up_after passed, a write may have committed",
        }
    }
}

/// The counts of every [`RepairEvent`] of one client since it was created.
#[derive(Debug, Default)]
pub struct RepairCounts {
    counts: [AtomicU64; RepairEvent::ALL.len()],
}

/// The counts of [`RepairCounts`] at one moment.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct RepairCountsSnapshot {
    pub transient_retried: u64,
    pub lost_reply_repeated: u64,
    pub lost_reply_called_again: u64,
    pub first_call_not_committed_called_again: u64,
    pub gave_up_nothing_written: u64,
    pub gave_up_outcome_unknown: u64,
}

impl RepairCounts {
    /// Counts one `event`.
    pub fn record(&self, event: RepairEvent) {
        let _previous = self.counts[event.position()].fetch_add(1, Ordering::Relaxed);
    }

    /// The counts now.
    pub fn snapshot(&self) -> RepairCountsSnapshot {
        let read = |event: RepairEvent| self.counts[event.position()].load(Ordering::Relaxed);
        RepairCountsSnapshot {
            transient_retried: read(RepairEvent::TransientRetried),
            lost_reply_repeated: read(RepairEvent::LostReplyRepeated),
            lost_reply_called_again: read(RepairEvent::LostReplyCalledAgain),
            first_call_not_committed_called_again: read(
                RepairEvent::FirstCallNotCommittedCalledAgain,
            ),
            gave_up_nothing_written: read(RepairEvent::GaveUpNothingWritten),
            gave_up_outcome_unknown: read(RepairEvent::GaveUpOutcomeUnknown),
        }
    }
}

/// The pause before retry number `retry` (from 0): [`RETRY_PAUSE_INITIAL`]
/// doubled once for each earlier retry, at most [`RETRY_PAUSE_CEILING`].
/// Pure.
pub fn pause_before_retry(retry: u32) -> Duration {
    let doublings = retry.min(RETRY_PAUSE_DOUBLINGS_LIMIT);
    RETRY_PAUSE_INITIAL
        .saturating_mul(1_u32 << doublings)
        .min(RETRY_PAUSE_CEILING)
}

/// The pause of retry number `retry` with jitter, at most `left`: a value from
/// half of [`pause_before_retry`] up to the whole of it.
pub fn jittered_pause(retry: u32, left: Duration) -> Duration {
    let base = pause_before_retry(retry);
    let half = base / 2;
    let span = u64::try_from((base - half).as_micros()).unwrap_or_else(|_| {
        panic!("jittered_pause: the pause {base:?} is above the ceiling {RETRY_PAUSE_CEILING:?}")
    });
    let extra = Duration::from_micros(rand::rng().random_range(0..=span));
    (half + extra).min(left)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_default_bound_is_five_seconds() {
        assert_eq!(GiveUpAfter::default().length(), Duration::from_secs(5));
    }

    #[test]
    fn a_bound_of_whole_microseconds_is_taken_and_any_other_is_refused() {
        assert_eq!(
            GiveUpAfter::new(Duration::from_millis(1_500)),
            Ok(GiveUpAfter::from_micros(1_500_000))
        );
        assert_eq!(
            GiveUpAfter::new(Duration::from_micros(1_500)),
            Ok(GiveUpAfter::from_micros(1_500))
        );
        assert_eq!(
            GiveUpAfter::new(Duration::from_nanos(1_500)),
            Err(GiveUpAfterRefused::NotWholeMicroseconds)
        );
        assert_eq!(
            GiveUpAfter::new(Duration::from_secs(u64::MAX)),
            Err(GiveUpAfterRefused::AboveMaximum)
        );
    }

    #[test]
    fn a_shorter_bound_of_the_call_wins_and_a_longer_one_does_not() {
        let bound = GiveUpAfter::from_micros(5_000_000);
        assert_eq!(
            bound.shortened_to(Duration::from_micros(300_900)),
            GiveUpAfter::from_micros(300_900)
        );
        assert_eq!(bound.shortened_to(Duration::from_secs(60)), bound);
        // A length above every bound is no shorter than the bound.
        assert_eq!(bound.shortened_to(Duration::MAX), bound);
    }

    #[test]
    fn time_left_is_left_until_the_bound_and_passed_from_it() {
        let bound = GiveUpAfter::from_micros(100_000);
        assert_eq!(
            bound.time_left(Duration::from_millis(40)),
            TimeLeft::Left(Duration::from_millis(60))
        );
        assert_eq!(
            bound.time_left(Duration::from_millis(100)),
            TimeLeft::Passed
        );
        assert_eq!(
            bound.time_left(Duration::from_millis(101)),
            TimeLeft::Passed
        );
        assert_eq!(
            GiveUpAfter::from_micros(0).time_left(Duration::ZERO),
            TimeLeft::Passed
        );
    }

    #[test]
    fn the_pause_doubles_to_the_ceiling() {
        assert_eq!(pause_before_retry(0), Duration::from_millis(25));
        assert_eq!(pause_before_retry(1), Duration::from_millis(50));
        assert_eq!(pause_before_retry(4), Duration::from_millis(400));
        assert_eq!(pause_before_retry(5), RETRY_PAUSE_CEILING);
        assert_eq!(pause_before_retry(u32::MAX), RETRY_PAUSE_CEILING);
    }

    #[test]
    fn a_jittered_pause_stays_between_half_the_base_and_the_time_left() {
        for retry in 0..8 {
            let base = pause_before_retry(retry);
            for _ in 0..50 {
                let pause = jittered_pause(retry, Duration::from_secs(60));
                assert!(pause >= base / 2 && pause <= base, "{pause:?} of {base:?}");
            }
        }
        assert_eq!(
            jittered_pause(5, Duration::from_millis(3)),
            Duration::from_millis(3)
        );
    }

    #[test]
    fn every_event_has_its_own_count() {
        let counts = RepairCounts::default();
        for (index, event) in RepairEvent::ALL.iter().enumerate() {
            assert_eq!(event.position(), index);
            for _ in 0..=index {
                counts.record(*event);
            }
        }
        assert_eq!(
            counts.snapshot(),
            RepairCountsSnapshot {
                transient_retried: 1,
                lost_reply_repeated: 2,
                lost_reply_called_again: 3,
                first_call_not_committed_called_again: 4,
                gave_up_nothing_written: 5,
                gave_up_outcome_unknown: 6,
            }
        );
    }
}
