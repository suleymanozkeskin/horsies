//! Retention periods and 1970-01-01 UTC epoch-aligned leaf window math.
//!
//! A finite retention class is identified by its period in whole days. Each
//! period class uses aligned leaves whose width is
//! `max(1, ceil(period_days / 16))` whole days, aligned to whole multiples of
//! `leaf_days` starting at `1970-01-01` UTC. Range partition bounds are
//! zero-tail 48-bit UTC midnight millisecond UUIDs
//! (`<12-hex-ms>-0000-0000-000000000000`).

use chrono::{DateTime, Datelike, Duration, NaiveDate, Utc};
use uuid::Uuid;

use crate::broker::contract_breach::ContractBreach;
use crate::core::defaults::{LEAVES_PER_PERIOD, RETENTION_PERIOD_MAXIMUM_DAYS};
use crate::core::history::identity::uuid7::MAX_UNIX_MILLISECONDS;

pub const MIN_RETENTION_DAYS: u16 = 1;
/// Fifty years, the upper bound of a finite retention class. The baseline
/// CHECK `perennial_retention_classes_shape_by_kind` holds the same bound.
pub const MAX_RETENTION_DAYS: u16 = RETENTION_PERIOD_MAXIMUM_DAYS;
/// Prefix of every finite period retention class key (`standard_<days>d`).
pub const PERIOD_CLASS_PREFIX: &str = "standard_";

/// Milliseconds in one UTC calendar day.
const MILLIS_PER_DAY: u64 = 86_400_000;

/// UTC epoch date (`1970-01-01`) to which all aligned partition windows anchor.
pub const EPOCH_DATE: NaiveDate = match NaiveDate::from_ymd_opt(1970, 1, 1) {
    Some(date) => date,
    None => panic!("1970-01-01 is a valid calendar date"),
};

/// The SQL text of an interval of `$days` whole days, as hours. `$days` is the
/// SQL text of an integer count of days.
///
/// A retention period is a count of days of 24 hours. PostgreSQL adds an
/// interval of days on the calendar of the `TimeZone` of the session, where
/// the day of a clock change has 23 or 25 hours; an interval of hours has one
/// length in every time zone. Every sum of a period in a statement uses this
/// text.
macro_rules! sql_days {
    ($days:literal) => {
        concat!("make_interval(hours => 24 * (", $days, ")::integer)")
    };
}
pub(crate) use sql_days;

// `period_days` is a smallint: every period fits.
const _: () = assert!(MAX_RETENTION_DAYS <= i16::MAX as u16);

/// Why a duration is not a retention period.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PeriodRefused {
    #[error("{period} is not a whole number of days; a retention period must be whole days")]
    NotWholeDays { period: Duration },
    #[error("{period} is shorter than {MIN_RETENTION_DAYS} day")]
    TooShort { period: Duration },
    #[error("{period} is longer than {MAX_RETENTION_DAYS} days")]
    TooLong { period: Duration },
}

/// Whole days within `MIN_RETENTION_DAYS..=MAX_RETENTION_DAYS`. Only
/// `parse_period` and `from_stored` build it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RetentionDays(u16);

impl RetentionDays {
    /// The days of a finite period, or why it is not one. Never rounds: a
    /// rounded period would keep records for a time the caller did not ask for.
    pub fn parse_period(period: Duration) -> Result<Self, PeriodRefused> {
        let whole_days = Duration::days(period.num_days());
        if whole_days != period {
            return Err(PeriodRefused::NotWholeDays { period });
        }
        match period.num_days() {
            days if days < i64::from(MIN_RETENTION_DAYS) => Err(PeriodRefused::TooShort { period }),
            days => u16::try_from(days)
                .ok()
                .filter(|days| *days <= MAX_RETENTION_DAYS)
                .map(Self)
                .ok_or(PeriodRefused::TooLong { period }),
        }
    }

    /// The days of a stored `period_days` value, or `None` when the value
    /// is outside the bounds that the schema CHECK holds.
    pub fn from_stored(days: i16) -> Option<Self> {
        u16::try_from(days)
            .ok()
            .filter(|days| (MIN_RETENTION_DAYS..=MAX_RETENTION_DAYS).contains(days))
            .map(Self)
    }

    pub fn get(self) -> u16 {
        self.0
    }

    /// The period in whole days.
    pub const fn days(self) -> u16 {
        self.0
    }

    /// Width of one aligned leaf partition for this retention class in whole
    /// days: `max(1, ceil(period_days / 16))`, matching the schema CHECK
    /// `perennial_retention_classes_shape_by_kind`.
    pub fn leaf_days(self) -> u16 {
        self.days().div_ceil(LEAVES_PER_PERIOD).max(1)
    }

    /// The value written to `perennial_retention_classes.period_days`.
    pub fn as_stored(self) -> i16 {
        // Lossless: the constant assertion above bounds every period.
        self.0 as i16
    }

    pub fn as_duration(self) -> Duration {
        Duration::days(i64::from(self.0))
    }

    /// The class key of this period: `standard_<days>d`.
    pub fn class_key(self) -> String {
        format!("{PERIOD_CLASS_PREFIX}{}d", self.0)
    }
}

/// Computes the half-open UTC date range `[lower, upper)` containing `date`,
/// aligned to whole multiples of `leaf_days` from [`EPOCH_DATE`] (`1970-01-01`).
///
/// A zero `leaf_days` is clamped to `1` so every window has strictly positive
/// width.
pub fn aligned_range_for_date(date: NaiveDate, leaf_days: u16) -> (NaiveDate, NaiveDate) {
    let width = i64::from(leaf_days.max(1));
    let days_since_epoch = date.signed_duration_since(EPOCH_DATE).num_days();
    let bucket = days_since_epoch.div_euclid(width);
    let lower_offset = bucket.saturating_mul(width);
    let upper_offset = lower_offset.saturating_add(width);
    let lower = EPOCH_DATE + Duration::days(lower_offset);
    let upper = EPOCH_DATE + Duration::days(upper_offset);
    (lower, upper)
}

/// Returns the aligned `[lower, upper)` UTC date windows covering `anchor_date`
/// plus `lead_leaves` consecutive future leaf widths ahead.
///
/// With `lead_leaves = 2`, returns 3 windows: the current aligned window plus
/// the next two whole aligned windows.
pub fn aligned_ranges_ahead(
    anchor_date: NaiveDate,
    leaf_days: u16,
    lead_leaves: u16,
) -> Vec<(NaiveDate, NaiveDate)> {
    let width = i64::from(leaf_days.max(1));
    let (first_lower, _) = aligned_range_for_date(anchor_date, leaf_days);
    let total = usize::from(lead_leaves).saturating_add(1);
    let mut windows = Vec::with_capacity(total);
    let mut lower = first_lower;
    for _ in 0..total {
        let upper = lower + Duration::days(width);
        windows.push((lower, upper));
        lower = upper;
    }
    windows
}

/// Returns every aligned `[lower, upper)` UTC date window intersecting the
/// inclusive date span `[from_date, to_date]`.
pub fn aligned_ranges_spanning(
    from_date: NaiveDate,
    to_date: NaiveDate,
    leaf_days: u16,
) -> Vec<(NaiveDate, NaiveDate)> {
    let (start, end) = if from_date <= to_date {
        (from_date, to_date)
    } else {
        (to_date, from_date)
    };
    let width = i64::from(leaf_days.max(1));
    let (mut lower, _) = aligned_range_for_date(start, leaf_days);
    let mut windows = Vec::new();
    while lower <= end {
        let upper = lower + Duration::days(width);
        windows.push((lower, upper));
        lower = upper;
    }
    windows
}

/// Builds the zero-tail boundary UUID representing UTC midnight `00:00:00.000Z`
/// on `date`: the 48-bit big-endian Unix millisecond timestamp followed by ten
/// zero bytes (`<12-hex-ms>-0000-0000-000000000000`).
///
/// Matches `perennial_uuid_time(uuid)` and PostgreSQL bytewise `uuid` ordering:
/// any UUIDv7 or engine UUIDv8 minted at or after `date 00:00:00Z` compares
/// `>= boundary_uuid(date)`, and any UUID minted strictly before `date`
/// compares `< boundary_uuid(date)`.
pub fn boundary_uuid(date: NaiveDate) -> Uuid {
    let days_since_epoch = date.signed_duration_since(EPOCH_DATE).num_days();
    let millis = u64::try_from(days_since_epoch)
        .unwrap_or(0)
        .saturating_mul(MILLIS_PER_DAY);
    boundary_uuid_from_millis(millis)
}

/// Builds a zero-tail boundary UUID from an explicit 48-bit Unix millisecond
/// timestamp.
pub fn boundary_uuid_from_millis(millis: u64) -> Uuid {
    let mut bytes = [0_u8; 16];
    bytes[0] = ((millis >> 40) & 0xff) as u8;
    bytes[1] = ((millis >> 32) & 0xff) as u8;
    bytes[2] = ((millis >> 24) & 0xff) as u8;
    bytes[3] = ((millis >> 16) & 0xff) as u8;
    bytes[4] = ((millis >> 8) & 0xff) as u8;
    bytes[5] = (millis & 0xff) as u8;
    Uuid::from_bytes(bytes)
}

/// The boundary UUID of the time `at`: exactly the ids below it have a time
/// before `at` (`perennial_uuid_time(id) < at`), so a list in the order of the ids
/// takes a time bound as an id. The time of an id is in whole milliseconds, so a
/// part of a millisecond counts up. A time before 1970 gives the lowest id, and a
/// time that no id can hold the highest one. Pure.
pub(crate) fn boundary_uuid_from_time(at: DateTime<Utc>) -> Uuid {
    let millis = match at.timestamp_subsec_nanos() % 1_000_000 {
        0 => at.timestamp_millis(),
        _ => at.timestamp_millis().saturating_add(1),
    };
    match u64::try_from(millis) {
        Err(_before_1970) => Uuid::nil(),
        Ok(_) if millis > MAX_UNIX_MILLISECONDS => Uuid::max(),
        Ok(millis) => boundary_uuid_from_millis(millis),
    }
}

/// Extracts the 48-bit UTC millisecond timestamp carried in the leading 6 bytes
/// of a boundary UUID, UUIDv7, or engine UUIDv8.
pub fn uuid_timestamp_millis(id: Uuid) -> i64 {
    let bytes = id.as_bytes();
    let millis = (u64::from(bytes[0]) << 40)
        | (u64::from(bytes[1]) << 32)
        | (u64::from(bytes[2]) << 24)
        | (u64::from(bytes[3]) << 16)
        | (u64::from(bytes[4]) << 8)
        | u64::from(bytes[5]);
    i64::try_from(millis).unwrap_or(i64::MAX)
}

/// Extracts the UTC timestamp carried in the leading 6 bytes of `id`.
pub fn uuid_utc_datetime(id: Uuid) -> Option<DateTime<Utc>> {
    DateTime::from_timestamp_millis(uuid_timestamp_millis(id))
}

/// Extracts the UTC calendar date carried in the leading 6 bytes of `id`.
pub fn uuid_utc_date(id: Uuid) -> Option<NaiveDate> {
    uuid_utc_datetime(id).map(|instant| instant.date_naive())
}

/// The first day of the id range `range`, from its lower bound `lower_id`. Pure.
///
/// Errors: the bound carries no time of the calendar.
pub fn first_day_of_range(range: &str, lower_id: Uuid) -> Result<NaiveDate, ContractBreach> {
    uuid_utc_date(lower_id).ok_or_else(|| {
        ContractBreach::does_not_decode(range, format!("its lower bound {lower_id} has no date"))
    })
}

/// Formats `date` as the leaf name suffix `YYYYMMDD`, as `to_char(date,
/// 'YYYYMMDD')` of the server writes it: a year after 9999 has five digits and
/// no sign. An id can carry such a time (its 48 bits reach the year 10889), and
/// no coverage pass creates a leaf for it: the name is a leaf that does not
/// exist, so a read of the id finds no run.
pub fn leaf_name_date_suffix(date: NaiveDate) -> String {
    format!("{:04}{:02}{:02}", date.year(), date.month(), date.day())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_period_is_whole_days_within_the_bounds() {
        assert_eq!(MAX_RETENTION_DAYS, 18_250);
        assert_eq!(
            RetentionDays::parse_period(Duration::days(7)).map(RetentionDays::get),
            Ok(7)
        );
        assert_eq!(
            RetentionDays::parse_period(Duration::days(18_250)).map(RetentionDays::get),
            Ok(18_250)
        );
        assert_eq!(
            RetentionDays::parse_period(Duration::hours(36)),
            Err(PeriodRefused::NotWholeDays {
                period: Duration::hours(36)
            })
        );
        assert_eq!(
            RetentionDays::parse_period(Duration::zero()),
            Err(PeriodRefused::TooShort {
                period: Duration::zero()
            })
        );
        assert_eq!(
            RetentionDays::parse_period(Duration::days(-3)),
            Err(PeriodRefused::TooShort {
                period: Duration::days(-3)
            })
        );
        assert_eq!(
            RetentionDays::parse_period(Duration::days(18_251)),
            Err(PeriodRefused::TooLong {
                period: Duration::days(18_251)
            })
        );
    }

    #[test]
    fn the_class_key_is_derived_from_the_period() {
        let week = RetentionDays::parse_period(Duration::days(7)).unwrap();
        assert_eq!(week.class_key(), "standard_7d");
        let longest = RetentionDays::parse_period(Duration::days(18_250)).unwrap();
        assert_eq!(longest.class_key(), "standard_18250d");
        assert_eq!(longest.as_stored(), 18_250);
        assert_eq!(RetentionDays::from_stored(18_250), Some(longest));
        assert_eq!(RetentionDays::from_stored(0), None);
        assert_eq!(RetentionDays::from_stored(18_251), None);
    }

    #[test]
    fn leaf_days_matches_ceiling_division_by_sixteen() {
        for (period_days, expected_leaf_days) in [
            (1_i64, 1_u16),
            (14, 1),
            (16, 1),
            (17, 2),
            (30, 2),
            (365, 23),
            (1_825, 115),
            (1_826, 115),
            (18_250, 1_141),
        ] {
            let period = RetentionDays::parse_period(Duration::days(period_days)).unwrap();
            assert_eq!(
                period.leaf_days(),
                expected_leaf_days,
                "period_days={period_days}"
            );
        }
    }

    #[test]
    fn aligned_range_anchors_to_unix_epoch_for_all_leaf_widths() {
        let epoch = NaiveDate::from_ymd_opt(1970, 1, 1).unwrap();
        assert_eq!(
            aligned_range_for_date(epoch, 1),
            (epoch, NaiveDate::from_ymd_opt(1970, 1, 2).unwrap())
        );
        assert_eq!(
            aligned_range_for_date(NaiveDate::from_ymd_opt(1970, 1, 23).unwrap(), 23),
            (epoch, NaiveDate::from_ymd_opt(1970, 1, 24).unwrap())
        );
        assert_eq!(
            aligned_range_for_date(NaiveDate::from_ymd_opt(1970, 1, 24).unwrap(), 23),
            (
                NaiveDate::from_ymd_opt(1970, 1, 24).unwrap(),
                NaiveDate::from_ymd_opt(1970, 2, 16).unwrap(),
            )
        );
        // Any date falls inside [lower, upper) with exact width leaf_days and
        // lower offset divisible by leaf_days.
        let sample = NaiveDate::from_ymd_opt(2026, 12, 7).unwrap();
        for leaf_days in [1_u16, 2, 23, 115, 1_141] {
            let (lower, upper) = aligned_range_for_date(sample, leaf_days);
            assert!(lower <= sample && sample < upper, "leaf_days={leaf_days}");
            assert_eq!((upper - lower).num_days(), i64::from(leaf_days));
            assert_eq!(
                lower.signed_duration_since(EPOCH_DATE).num_days() % i64::from(leaf_days),
                0
            );
        }
    }

    #[test]
    fn aligned_ranges_ahead_produces_contiguous_windows() {
        let anchor = NaiveDate::from_ymd_opt(2026, 12, 7).unwrap();
        let windows = aligned_ranges_ahead(anchor, 23, 2);
        assert_eq!(windows.len(), 3);
        assert!(windows[0].0 <= anchor && anchor < windows[0].1);
        assert_eq!(windows[0].1, windows[1].0);
        assert_eq!(windows[1].1, windows[2].0);
        for (lower, upper) in &windows {
            assert_eq!((*upper - *lower).num_days(), 23);
        }
    }

    #[test]
    fn boundary_uuid_encodes_zero_tail_utc_midnight_millis() {
        assert_eq!(
            boundary_uuid(EPOCH_DATE),
            Uuid::parse_str("00000000-0000-0000-0000-000000000000").unwrap()
        );
        let date = NaiveDate::from_ymd_opt(2026, 12, 7).unwrap();
        let boundary = boundary_uuid(date);
        let text = boundary.to_string();
        assert!(text.ends_with("-0000-0000-000000000000"), "{text}");
        assert_eq!(uuid_utc_date(boundary), Some(date));
        assert_eq!(
            uuid_timestamp_millis(boundary),
            date.signed_duration_since(EPOCH_DATE).num_days() * 86_400_000
        );
        let next_day = boundary_uuid(NaiveDate::from_ymd_opt(2026, 12, 8).unwrap());
        assert!(boundary < next_day);
        assert_eq!(leaf_name_date_suffix(date), "20261207");
    }

    /// The last time that the 48 bits of an id can carry has a leaf name that
    /// is an SQL identifier, with the five digits of its year.
    #[test]
    fn a_leaf_name_suffix_after_the_year_9999_has_digits_only() {
        let last = uuid_utc_date(Uuid::from_u128(u128::MAX)).expect("a time of the calendar");
        assert_eq!(leaf_name_date_suffix(last), "108890802");
        assert_eq!(
            leaf_name_date_suffix(NaiveDate::from_ymd_opt(9999, 12, 31).unwrap()),
            "99991231"
        );
    }

    #[test]
    fn a_period_in_a_statement_is_a_count_of_hours() {
        assert_eq!(
            crate::core::history::periods::sql_days!("c.period_days"),
            "make_interval(hours => 24 * (c.period_days)::integer)"
        );
    }

    /// The boundary of a time parts the ids at that time: an id of the same
    /// millisecond is below it only when the time has a part of a millisecond.
    #[test]
    fn the_boundary_uuid_of_a_time_parts_the_ids_before_it_from_the_others() {
        use crate::core::history::identity::uuid7::mint_task_id_at;
        const MILLIS: i64 = 1_796_688_123_456;
        let boundary_at = |micros: i64| {
            boundary_uuid_from_time(DateTime::from_timestamp_micros(micros).expect("a time"))
        };
        let id_at = |millis: i64| mint_task_id_at(millis).expect("an id");

        assert!(id_at(MILLIS - 1) < boundary_at(MILLIS * 1_000));
        assert!(id_at(MILLIS) >= boundary_at(MILLIS * 1_000));
        assert!(id_at(MILLIS) < boundary_at(MILLIS * 1_000 + 1));
        assert!(id_at(MILLIS + 1) >= boundary_at(MILLIS * 1_000 + 1));
        assert_eq!(boundary_at(-1), Uuid::nil());
        assert_eq!(boundary_at(-5_000_000), Uuid::nil());
        assert_eq!(
            boundary_uuid_from_time(DateTime::<Utc>::MAX_UTC),
            Uuid::max()
        );
    }
}
