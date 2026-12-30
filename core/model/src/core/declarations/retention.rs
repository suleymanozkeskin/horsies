//! How long the ended runs of an app stay: the retention classes.

use super::UnknownStoredCode;

/// Upper bound on `perennial_retention_classes.period_days` (50 years).
pub const RETENTION_PERIOD_MAXIMUM: i16 = 18_250;

/// Target leaf count per retention period (`leaf_days = max(1, ceil(days / 16))`).
pub const RETENTION_LEAVES_PER_PERIOD: i16 = 16;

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

#[cfg(test)]
mod tests {
    use super::{RetentionKind, RetentionPeriodOutOfRange};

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
