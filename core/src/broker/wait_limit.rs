//! The wait limit of a caller wait.
//!
//! Caller waits run over the shared process listener with bounded internal wait
//! slices and hold no pooled database connection across waits, so any
//! duration or unlimited wait (`NoLimit` / `None`) is permitted. A limit of
//! zero reads the answer once and gives it: the run is open or it is not.
//!
//! The caller builds a [`WaitLimit`]. A client reads it with
//! [`WaitLimit::as_read_limit`], and core reads take `Option<Duration>` with
//! `WaitLimit::parse`.

use std::time::Duration;

use tokio::time::Instant;

/// How long a caller wait may last.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WaitLimit {
    /// Wait until the target condition settles, with no upper timeout.
    NoLimit,
    /// Wait at most this duration. Zero reads the answer once.
    Within(Duration),
}

/// A wait limit used internally by core wait loops.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CheckedWaitLimit {
    /// Wait until the condition settles.
    NoLimit,
    /// Wait at most this duration (zero: read once).
    Within(Duration),
}

impl CheckedWaitLimit {
    /// The instant at which a wait that started at `start` ends, or `None`
    /// for an unlimited wait (or a duration so large that `start + duration`
    /// exceeds the monotonic clock's representable range).
    pub(crate) fn deadline_from(self, start: Instant) -> Option<Instant> {
        match self {
            Self::NoLimit => None,
            Self::Within(length) => start.checked_add(length),
        }
    }
}

impl WaitLimit {
    /// The `Option<Duration>` representation taken by core reads: `None`
    /// waits with no timeout; `Some` waits at most that duration. Pure.
    pub fn as_read_limit(self) -> Option<Duration> {
        match self {
            Self::NoLimit => None,
            Self::Within(limit) => Some(limit),
        }
    }

    /// The limit of a core read (`None`: no limit; `Some(d)`: at most `d`,
    /// zero included). Pure.
    pub(crate) fn parse(timeout: Option<Duration>) -> CheckedWaitLimit {
        match timeout {
            None => CheckedWaitLimit::NoLimit,
            Some(limit) => CheckedWaitLimit::Within(limit),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zero_duration_is_a_limit_that_reads_once() {
        assert_eq!(
            WaitLimit::Within(Duration::ZERO).as_read_limit(),
            Some(Duration::ZERO)
        );
        let start = Instant::now();
        let limit = WaitLimit::parse(Some(Duration::ZERO));
        assert_eq!(limit, CheckedWaitLimit::Within(Duration::ZERO));
        assert_eq!(limit.deadline_from(start), Some(start));
    }

    #[test]
    fn any_duration_is_accepted_without_artificial_cap() {
        let cases = [
            Duration::ZERO,
            Duration::from_nanos(1),
            Duration::from_millis(1_500),
            Duration::from_secs(7_200),
            Duration::from_secs(60 * 86_400),
            Duration::from_secs(365 * 86_400),
            Duration::MAX,
        ];
        for limit in cases {
            assert_eq!(
                WaitLimit::Within(limit).as_read_limit(),
                Some(limit),
                "{limit:?}"
            );
            assert_eq!(
                WaitLimit::parse(Some(limit)),
                CheckedWaitLimit::Within(limit),
                "{limit:?}"
            );
        }
    }

    #[test]
    fn no_limit_has_no_deadline() {
        assert_eq!(WaitLimit::NoLimit.as_read_limit(), None);
        assert_eq!(WaitLimit::parse(None), CheckedWaitLimit::NoLimit);
        assert_eq!(
            CheckedWaitLimit::NoLimit.deadline_from(Instant::now()),
            None
        );
    }

    #[test]
    fn long_and_maximum_wait_deadlines_never_panic() {
        let start = Instant::now();
        let one_year = Duration::from_secs(365 * 86_400);
        let yearly = WaitLimit::parse(Some(one_year));
        assert_eq!(yearly.deadline_from(start), start.checked_add(one_year));

        let extreme = WaitLimit::parse(Some(Duration::MAX));
        // Overflowing monotonic clock returns None cleanly instead of panicking.
        assert_eq!(extreme.deadline_from(start), None);
    }
}
