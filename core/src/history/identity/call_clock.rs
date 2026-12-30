//! The clock of the database at a call that makes a run: the time that the due
//! time of the run counts from, and the check of the time that the client's id
//! carries.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Duration, Utc};

use perennial_core_model::core::defaults::MAX_CLIENT_CLOCK_SKEW_SECS;

/// The two times of the database that a call reads in one statement.
///
/// A call can run in a transaction that its caller opened long before it, so
/// the start of the transaction is not the time of the call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CallClock {
    /// `perennial_now()`, the start of the transaction.
    pub(crate) transaction_start: DateTime<Utc>,
    /// `perennial_clock_timestamp()`, the time of the call.
    pub(crate) called_at: DateTime<Utc>,
}

/// An id that no client with a right clock makes for the call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct IdTimeTooFar {
    /// The time of the database that the time of the id is too far from.
    pub(crate) from: DateTime<Utc>,
}

impl CallClock {
    /// The time that a call without a due time makes its run due at, and that a
    /// delay counts from: the time of the call. It is never before the start of
    /// the transaction, also when the clock of the server went back since: the
    /// stored start time of a workflow run is the start of the transaction, and
    /// no run is due before it. Pure.
    pub(crate) fn counts_from(self) -> DateTime<Utc> {
        self.called_at.max(self.transaction_start)
    }

    /// Checks `id_time`, the time that a client's id carries. A client with a
    /// right clock makes the id of a call between the start of the transaction
    /// and the call. Its clock may be `MAX_CLIENT_CLOCK_SKEW_SECS` behind or
    /// ahead. Pure.
    ///
    /// Errors: [`IdTimeTooFar`] for a time outside these bounds.
    pub(crate) fn check_id_time(self, id_time: DateTime<Utc>) -> Result<(), IdTimeTooFar> {
        let skew = Duration::seconds(MAX_CLIENT_CLOCK_SKEW_SECS);
        if id_time - self.called_at > skew {
            return Err(IdTimeTooFar {
                from: self.called_at,
            });
        }
        if self.transaction_start - id_time > skew {
            return Err(IdTimeTooFar {
                from: self.transaction_start,
            });
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A call at the end of a transaction that is open for `open_for` seconds.
    fn call_after(open_for: i64) -> CallClock {
        let transaction_start = DateTime::from_timestamp(1_800_000_000, 0).expect("a time");
        CallClock {
            transaction_start,
            called_at: transaction_start + Duration::seconds(open_for),
        }
    }

    #[test]
    fn a_due_time_counts_from_the_call_and_never_from_before_the_transaction() {
        let late = call_after(3_600);
        assert_eq!(late.counts_from(), late.called_at);
        let after_the_clock_went_back = call_after(-2);
        assert_eq!(
            after_the_clock_went_back.counts_from(),
            after_the_clock_went_back.transaction_start
        );
    }

    fn check(clock: CallClock, from_start: i64) -> Result<(), IdTimeTooFar> {
        clock.check_id_time(clock.transaction_start + Duration::seconds(from_start))
    }

    #[test]
    fn an_id_made_while_the_transaction_was_open_fits_however_long_it_was_open() {
        let clock = call_after(3_600);
        for from_start in [0, 1_800, 3_600] {
            assert_eq!(check(clock, from_start), Ok(()), "{from_start} s");
        }
    }

    #[test]
    fn a_client_clock_may_be_the_skew_behind_the_start_or_ahead_of_the_call() {
        let clock = call_after(3_600);
        let skew = MAX_CLIENT_CLOCK_SKEW_SECS;
        assert_eq!(check(clock, -skew), Ok(()));
        assert_eq!(check(clock, 3_600 + skew), Ok(()));
        assert_eq!(
            check(clock, -skew - 1),
            Err(IdTimeTooFar {
                from: clock.transaction_start
            })
        );
        assert_eq!(
            check(clock, 3_600 + skew + 1),
            Err(IdTimeTooFar {
                from: clock.called_at
            })
        );
    }
}
