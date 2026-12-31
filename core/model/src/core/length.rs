//! Lengths of time as whole microseconds: the one unit of every length on
//! the wire and in storage. A length goes to a `Duration` with
//! [`Duration::from_micros`]; this module holds the two conversions that
//! `Duration` does not give.

use std::time::Duration;

/// Microseconds in one millisecond.
pub(crate) const MICROS_PER_MILLI: u64 = 1_000;

/// `duration` in whole microseconds. A part below one microsecond is cut
/// off: a `Duration` that a core setting holds is a whole number of
/// microseconds or milliseconds, never finer.
///
/// A `duration` above `u64::MAX` microseconds (about 584,000 years) is a
/// defect of the caller, which holds only bounded lengths: it panics with the
/// value, and never clamps.
pub fn whole_micros(duration: Duration) -> u64 {
    match u64::try_from(duration.as_micros()) {
        Ok(micros) => micros,
        Err(_overflow) => panic!(
            "the length {duration:?} does not fit whole microseconds in a u64: a caller must \
             bound every length that it sends"
        ),
    }
}

/// `millis` as whole microseconds: the unit change of a clock that counts
/// whole milliseconds (an event-loop clock of one process). The product
/// cannot overflow for a clock that started in this process (it would need
/// 584,000 years); an overflow is a defect and panics with the value.
pub fn micros_of_millis(millis: u64) -> u64 {
    match millis.checked_mul(MICROS_PER_MILLI) {
        Some(micros) => micros,
        None => panic!("{millis} ms does not fit whole microseconds in a u64"),
    }
}

/// `micros` as whole milliseconds, rounded UP. A PostgreSQL setting takes
/// whole milliseconds; a length rounded up never ends before it was asked
/// to, so "not earlier than its length" holds. A `micros` of 0 stays 0.
/// The sum cannot overflow: the result is at most `u64::MAX / 1000 + 1`.
pub const fn millis_rounded_up(micros: u64) -> u64 {
    micros / MICROS_PER_MILLI + (!micros.is_multiple_of(MICROS_PER_MILLI)) as u64
}

/// `duration` as whole milliseconds, rounded UP (see [`millis_rounded_up`]). A part below
/// one microsecond counts too: the time that is left until a deadline can be that short.
pub fn duration_millis_rounded_up(duration: Duration) -> u64 {
    let part_of_a_micro = !duration.subsec_nanos().is_multiple_of(1_000);
    millis_rounded_up(whole_micros(duration).saturating_add(u64::from(part_of_a_micro)))
}

/// The text of a PostgreSQL time setting (`statement_timeout`,
/// `lock_timeout`, `idle_in_transaction_session_timeout`) for `duration`:
/// whole milliseconds rounded UP, with the `ms` unit. A `duration` below one
/// millisecond becomes `1ms`, never `0ms`, which PostgreSQL reads as "no
/// limit". Only a `duration` of zero is `0ms`.
pub fn postgres_millis_setting(duration: Duration) -> String {
    format!("{}ms", duration_millis_rounded_up(duration))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_length_with_a_part_below_one_millisecond_rounds_up() {
        assert_eq!(millis_rounded_up(0), 0);
        assert_eq!(millis_rounded_up(1), 1);
        assert_eq!(millis_rounded_up(999), 1);
        assert_eq!(millis_rounded_up(1_000), 1);
        assert_eq!(millis_rounded_up(1_001), 2);
        assert_eq!(millis_rounded_up(u64::MAX), u64::MAX / 1_000 + 1);
    }

    #[test]
    fn whole_micros_keeps_a_part_below_one_millisecond() {
        assert_eq!(whole_micros(Duration::from_micros(1_500)), 1_500);
        assert_eq!(whole_micros(Duration::from_secs(2)), 2_000_000);
    }

    /// A PostgreSQL setting takes whole milliseconds: the length rounds up, so
    /// the wait is never shorter than asked, and a part below one
    /// millisecond never becomes `0ms` (no limit).
    #[test]
    fn a_postgres_setting_rounds_the_length_up_to_whole_milliseconds() {
        assert_eq!(postgres_millis_setting(Duration::from_nanos(1)), "1ms");
        assert_eq!(
            postgres_millis_setting(Duration::from_nanos(1_000_001)),
            "2ms"
        );
        assert_eq!(postgres_millis_setting(Duration::from_micros(1)), "1ms");
        assert_eq!(postgres_millis_setting(Duration::from_micros(1_000)), "1ms");
        assert_eq!(postgres_millis_setting(Duration::from_micros(1_001)), "2ms");
        assert_eq!(postgres_millis_setting(Duration::from_micros(2_500)), "3ms");
        assert_eq!(postgres_millis_setting(Duration::from_secs(30)), "30000ms");
    }

    #[test]
    fn a_millisecond_clock_value_is_a_thousand_microseconds_each() {
        assert_eq!(micros_of_millis(0), 0);
        assert_eq!(micros_of_millis(5_200), 5_200_000);
    }

    #[test]
    #[should_panic(expected = "does not fit whole microseconds")]
    fn a_length_over_the_u64_microseconds_is_a_defect() {
        let _ = whole_micros(Duration::from_secs(u64::MAX));
    }
}
