//! Retention periods: how long a finite class keeps a record.
//!
//! A finite retention class is identified by its period in whole days. The
//! class key is derived from the period (`standard_<days>d`), so a key always
//! means one duration. Each period class uses aligned leaves whose width is
//! `max(1, ceil(period_days / 16))` whole days.

use chrono::Duration;

use crate::core::defaults::{LEAVES_PER_PERIOD, RETENTION_PERIOD_MAXIMUM_DAYS};

pub const MIN_RETENTION_DAYS: u16 = 1;
/// Fifty years, the upper bound of a finite retention class. The baseline
/// CHECK `horsies_retention_classes_shape_by_kind` holds the same bound.
pub const MAX_RETENTION_DAYS: u16 = RETENTION_PERIOD_MAXIMUM_DAYS;
/// 30 days gives `standard_30d`, the key of the default class.
pub const PERIOD_CLASS_PREFIX: &str = "standard_";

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
    /// The default period: 30 days.
    pub const DEFAULT: Self = Self(30);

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
    /// `horsies_retention_classes_shape_by_kind`.
    pub fn leaf_days(self) -> u16 {
        self.days().div_ceil(LEAVES_PER_PERIOD).max(1)
    }

    /// The value written to `horsies_retention_classes.period_days`.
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
        assert_eq!(RetentionDays::DEFAULT.class_key(), "standard_30d");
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
}
