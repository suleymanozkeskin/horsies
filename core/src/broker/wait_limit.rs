//! The wait limit of a caller wait, checked once before any read.
//!
//! Caller waits run over the shared process listener with bounded internal wait
//! slices and hold no pooled database connection across waits, so any positive
//! duration or unlimited wait (`NoLimit` / `None`) is permitted. A zero
//! duration is refused before any read.
//!
//! The caller builds a [`WaitLimit`]. A client checks a `Within` limit with
//! [`WaitLimit::as_read_limit`] before any statement, and core reads validate
//! `Option<Duration>` with `WaitLimit::parse`.

use std::time::Duration;

use tokio::time::Instant;

/// How long a caller wait may last.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WaitLimit {
    /// Wait until the target condition settles, with no upper timeout.
    NoLimit,
    /// Wait at most this positive duration. Zero is refused.
    Within(Duration),
}

/// A positive wait duration (`> Duration::ZERO`). Only [`BoundedWait::try_from`]
/// builds one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct BoundedWait(Duration);

impl BoundedWait {
    /// The length of the wait.
    pub(crate) const fn duration(self) -> Duration {
        self.0
    }
}

impl TryFrom<Duration> for BoundedWait {
    type Error = WaitLimitRefused;

    /// Accept any strictly positive duration; refuse `Duration::ZERO`. Pure.
    fn try_from(limit: Duration) -> Result<Self, Self::Error> {
        if limit.is_zero() {
            return Err(WaitLimitRefused::ZeroDuration);
        }
        Ok(Self(limit))
    }
}

/// Why a caller wait limit is refused before any read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum WaitLimitRefused {
    /// A bounded wait must be strictly greater than zero.
    #[error("wait limit must be greater than zero")]
    ZeroDuration,
}

/// A validated wait limit used internally by core wait loops.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CheckedWaitLimit {
    /// Wait until the condition settles.
    NoLimit,
    /// Wait at most this positive duration.
    Within(BoundedWait),
}

impl CheckedWaitLimit {
    /// The instant at which a wait that started at `start` ends, or `None`
    /// for an unlimited wait (or a duration so large that `start + duration`
    /// exceeds the monotonic clock's representable range).
    pub(crate) fn deadline_from(self, start: Instant) -> Option<Instant> {
        match self {
            Self::NoLimit => None,
            Self::Within(bounded) => start.checked_add(bounded.duration()),
        }
    }
}

impl WaitLimit {
    /// Convert to the `Option<Duration>` representation taken by core reads:
    /// `None` waits with no timeout; `Some` waits at most that positive duration.
    /// Pure.
    ///
    /// Errors: [`WaitLimitRefused::ZeroDuration`] for `Within(Duration::ZERO)`.
    pub fn as_read_limit(self) -> Result<Option<Duration>, WaitLimitRefused> {
        match self {
            Self::NoLimit => Ok(None),
            Self::Within(limit) => {
                BoundedWait::try_from(limit).map(|bounded| Some(bounded.duration()))
            }
        }
    }

    /// Parse the limit of a core read (`None`: no limit; `Some(d)`: positive
    /// duration `d`). Pure.
    ///
    /// Errors: [`WaitLimitRefused::ZeroDuration`] for `Some(Duration::ZERO)`.
    pub(crate) fn parse(timeout: Option<Duration>) -> Result<CheckedWaitLimit, WaitLimitRefused> {
        match timeout {
            None => Ok(CheckedWaitLimit::NoLimit),
            Some(limit) => BoundedWait::try_from(limit).map(CheckedWaitLimit::Within),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zero_duration_is_refused() {
        assert_eq!(
            BoundedWait::try_from(Duration::ZERO),
            Err(WaitLimitRefused::ZeroDuration)
        );
        assert_eq!(
            WaitLimit::Within(Duration::ZERO).as_read_limit(),
            Err(WaitLimitRefused::ZeroDuration)
        );
        assert_eq!(
            WaitLimit::parse(Some(Duration::ZERO)),
            Err(WaitLimitRefused::ZeroDuration)
        );
        assert_eq!(
            WaitLimitRefused::ZeroDuration.to_string(),
            "wait limit must be greater than zero"
        );
    }

    #[test]
    fn any_positive_duration_is_accepted_without_artificial_cap() {
        let cases = [
            Duration::from_nanos(1),
            Duration::from_millis(1_500),
            Duration::from_secs(7_200),
            Duration::from_secs(60 * 86_400),
            Duration::from_secs(365 * 86_400),
            Duration::MAX,
        ];
        for limit in cases {
            assert_eq!(
                BoundedWait::try_from(limit).map(BoundedWait::duration),
                Ok(limit),
                "{limit:?}"
            );
            assert_eq!(
                WaitLimit::Within(limit).as_read_limit(),
                Ok(Some(limit)),
                "{limit:?}"
            );
            assert_eq!(
                WaitLimit::parse(Some(limit)),
                Ok(CheckedWaitLimit::Within(BoundedWait(limit))),
                "{limit:?}"
            );
        }
    }

    #[test]
    fn no_limit_has_no_deadline() {
        assert_eq!(WaitLimit::NoLimit.as_read_limit(), Ok(None));
        assert_eq!(WaitLimit::parse(None), Ok(CheckedWaitLimit::NoLimit));
        assert_eq!(
            CheckedWaitLimit::NoLimit.deadline_from(Instant::now()),
            None
        );
    }

    #[test]
    fn long_and_maximum_wait_deadlines_never_panic() {
        let start = Instant::now();
        let one_year = Duration::from_secs(365 * 86_400);
        let yearly = WaitLimit::parse(Some(one_year)).expect("one-year wait accepted");
        assert_eq!(yearly.deadline_from(start), start.checked_add(one_year));

        let extreme = WaitLimit::parse(Some(Duration::MAX)).expect("Duration::MAX accepted");
        // Overflowing monotonic clock returns None cleanly instead of panicking.
        assert_eq!(extreme.deadline_from(start), None);
    }
}
