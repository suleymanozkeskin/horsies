//! How long the ended runs of an app stay: the retention classes.

use super::UnknownStoredCode;

/// Upper bound on `perennial_retention_classes.period_days` (50 years).
pub const RETENTION_PERIOD_MAXIMUM: i16 = 18_250;

/// Target leaf count per retention period (`leaf_days = max(1, ceil(days / 16))`).
pub const RETENTION_LEAVES_PER_PERIOD: i16 = 16;

/// The longest period whose class has an id of its own. Reason: the ids are positive
/// `smallint` values, and two families with every period up to
/// [`RETENTION_PERIOD_MAXIMUM`] do not fit in them.
const LONGEST_PERIOD_WITH_ITS_OWN_ID: i16 = 16_000;

/// The first id of the classes with a longer period, which take the next free id.
pub const FIRST_ID_OF_LONG_PERIODS: i16 = 2 * LONGEST_PERIOD_WITH_ITS_OWN_ID + 3;

/// Fact-table family of a retention class (`perennial_retention_classes.family`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(i16)]
pub enum RetentionFamily {
    Task = 1,
    Workflow = 2,
}

impl RetentionFamily {
    pub const fn as_i16(self) -> i16 {
        self as i16
    }

    pub fn from_i16(code: i16) -> Result<Self, UnknownStoredCode> {
        match code {
            1 => Ok(Self::Task),
            2 => Ok(Self::Workflow),
            other => Err(UnknownStoredCode {
                column: "retention family",
                code: other,
            }),
        }
    }
}

/// Retention duration mode (`perennial_retention_classes.kind`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum RetentionKind {
    /// Whole-day retention period (`1..=18_250`), with leaf width `max(1, ceil(days / 16))`.
    Period { days: i16 },
    /// Permanent retention with a single partition leaf.
    Forever,
}

impl RetentionKind {
    pub const fn code(self) -> i16 {
        match self {
            Self::Period { .. } => 1,
            Self::Forever => 2,
        }
    }

    pub const fn period_days(self) -> Option<i16> {
        match self {
            Self::Period { days } => Some(days),
            Self::Forever => None,
        }
    }

    /// Computes `max(1, ceil(days / 16))` for a valid period, or `None` for `Forever`.
    ///
    /// Errors: [`RetentionPeriodOutOfRange`] for a period outside
    /// `1..=RETENTION_PERIOD_MAXIMUM`. Pure.
    pub fn leaf_days(self) -> Result<Option<i16>, RetentionPeriodOutOfRange> {
        match self {
            // The sum never overflows: the period is at most `RETENTION_PERIOD_MAXIMUM`.
            Self::Period { days } if (1..=RETENTION_PERIOD_MAXIMUM).contains(&days) => Ok(Some(
                (days + RETENTION_LEAVES_PER_PERIOD - 1) / RETENTION_LEAVES_PER_PERIOD,
            )),
            Self::Period { days } => Err(RetentionPeriodOutOfRange { days }),
            Self::Forever => Ok(None),
        }
    }
}

/// A retention period outside `1..=RETENTION_PERIOD_MAXIMUM`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("retention period_days {days} out of range 1..={RETENTION_PERIOD_MAXIMUM}")]
pub struct RetentionPeriodOutOfRange {
    pub days: i16,
}

/// One retention class identity (`(family, kind)`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct RetentionClassDeclaration {
    pub family: RetentionFamily,
    pub kind: RetentionKind,
}

/// The id (`perennial_retention_classes.retention_class_id`) that a new class takes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetentionClassId {
    /// The class alone gives the id, so it means this class in every database and at
    /// every time. A process or a lost call can hold an id longer than its row lives:
    /// a failover can lose the row, and then no other class can take the id.
    OfTheClass(i16),
    /// The next free id from [`FIRST_ID_OF_LONG_PERIODS`] on: a period of more than
    /// 16,000 days (43 years). After a failover such an id can mean another period of
    /// that length.
    NextOfLongPeriods,
}

impl RetentionClassDeclaration {
    /// The id that a registration gives this class when it has no row yet: 1 and 2 for
    /// the forever class of the tasks and of the workflows, then two ids for each day of
    /// a period. Pure.
    ///
    /// Errors: [`RetentionPeriodOutOfRange`] for a period outside
    /// `1..=RETENTION_PERIOD_MAXIMUM`.
    pub fn id_of_a_new_class(self) -> Result<RetentionClassId, RetentionPeriodOutOfRange> {
        let family = self.family.as_i16();
        match self.kind {
            RetentionKind::Forever => Ok(RetentionClassId::OfTheClass(family)),
            RetentionKind::Period { days } => match days {
                1..=LONGEST_PERIOD_WITH_ITS_OWN_ID => {
                    Ok(RetentionClassId::OfTheClass(2 * days + family))
                }
                days if (1..=RETENTION_PERIOD_MAXIMUM).contains(&days) => {
                    Ok(RetentionClassId::NextOfLongPeriods)
                }
                _ => Err(RetentionPeriodOutOfRange { days }),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::{
        RetentionClassDeclaration, RetentionClassId, RetentionFamily, RetentionKind,
        RetentionPeriodOutOfRange, FIRST_ID_OF_LONG_PERIODS,
    };

    #[test]
    fn two_classes_never_have_one_id_and_a_period_of_43_years_takes_the_next_free_one() {
        let mut taken = HashSet::new();
        for family in [RetentionFamily::Task, RetentionFamily::Workflow] {
            let id = |kind| RetentionClassDeclaration { family, kind }.id_of_a_new_class();
            let periods = (1..=16_000).map(|days| RetentionKind::Period { days });
            for kind in periods.chain([RetentionKind::Forever]) {
                let Ok(RetentionClassId::OfTheClass(id)) = id(kind) else {
                    panic!("{kind:?} has no id of its own");
                };
                assert!(
                    (1..FIRST_ID_OF_LONG_PERIODS).contains(&id),
                    "{kind:?}: {id}"
                );
                assert!(taken.insert(id), "{family:?} {kind:?} shares the id {id}");
            }
            for days in [16_001, 18_250] {
                let long = id(RetentionKind::Period { days });
                assert_eq!(long, Ok(RetentionClassId::NextOfLongPeriods), "{days}");
            }
            for days in [-1, 0, 18_251] {
                let refused = Err(RetentionPeriodOutOfRange { days });
                assert_eq!(id(RetentionKind::Period { days }), refused);
            }
        }
        assert_eq!(taken.len(), 32_002);
    }

    #[test]
    fn retention_kind_leaf_days_bounds_and_formula() {
        for (days, leaf_days) in [(1, 1), (16, 1), (17, 2), (100, 7), (18_250, 1_141)] {
            assert_eq!(
                RetentionKind::Period { days }.leaf_days(),
                Ok(Some(leaf_days))
            );
        }
        assert_eq!(RetentionKind::Forever.leaf_days(), Ok(None));
        for days in [0, -5, 18_251] {
            assert_eq!(
                RetentionKind::Period { days }.leaf_days(),
                Err(RetentionPeriodOutOfRange { days })
            );
        }
    }
}
