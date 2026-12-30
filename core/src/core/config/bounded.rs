//! A whole number with bounds that the type carries.
//!
//! The config parser builds each bounded value, so a value outside its
//! bounds never exists past the parse. A refused value names its bounds.

use std::num::{NonZeroU32, NonZeroU64};

use serde::{de::Error as _, Deserialize, Deserializer, Serialize, Serializer};

/// A whole number from `MIN` to `MAX`, both included. Only
/// [`TryFrom<u32>`] and [`BoundedU32::from_constant`] build one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BoundedU32<const MIN: u32, const MAX: u32>(u32);

/// A number outside the bounds of its [`BoundedU32`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("{value} is outside {min}..={max}")]
pub struct OutOfBounds {
    pub value: u32,
    pub min: u32,
    pub max: u32,
}

impl<const MIN: u32, const MAX: u32> BoundedU32<MIN, MAX> {
    /// The smallest value, `MIN`.
    pub const SMALLEST: Self = Self::from_constant(MIN);
    /// The largest value, `MAX`.
    pub const LARGEST: Self = Self::from_constant(MAX);

    /// A constant value. Use it only in a `const` item: a value outside the
    /// bounds then fails the build. Called at run time, it panics instead.
    pub const fn from_constant(value: u32) -> Self {
        assert!(
            MIN <= value && value <= MAX,
            "a bounded constant is outside its bounds"
        );
        Self(value)
    }

    /// The number.
    pub const fn get(self) -> u32 {
        self.0
    }
}

impl<const MIN: u32, const MAX: u32> TryFrom<u32> for BoundedU32<MIN, MAX> {
    type Error = OutOfBounds;

    fn try_from(value: u32) -> Result<Self, OutOfBounds> {
        match (MIN..=MAX).contains(&value) {
            true => Ok(Self(value)),
            false => Err(OutOfBounds {
                value,
                min: MIN,
                max: MAX,
            }),
        }
    }
}

impl<const MIN: u32, const MAX: u32> From<BoundedU32<MIN, MAX>> for u32 {
    fn from(bounded: BoundedU32<MIN, MAX>) -> Self {
        bounded.0
    }
}

/// A count whose smallest value is 1 is never 0.
impl<const MAX: u32> From<BoundedU32<1, MAX>> for NonZeroU32 {
    fn from(bounded: BoundedU32<1, MAX>) -> Self {
        // `bounded.0 >= 1`, so the subtraction cannot wrap.
        NonZeroU32::MIN.saturating_add(bounded.0 - 1)
    }
}

impl<const MIN: u32, const MAX: u32> Serialize for BoundedU32<MIN, MAX> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_u32(self.0)
    }
}

impl<'de, const MIN: u32, const MAX: u32> Deserialize<'de> for BoundedU32<MIN, MAX> {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = u32::deserialize(deserializer)?;
        Self::try_from(value).map_err(D::Error::custom)
    }
}

/// A 64-bit whole number from `MIN` to `MAX`, both included. Only
/// [`TryFrom<u64>`] and [`BoundedU64::from_constant`] build one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BoundedU64<const MIN: u64, const MAX: u64>(u64);

/// A 64-bit number outside the bounds of its [`BoundedU64`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("{value} is outside {min}..={max}")]
pub struct OutOfBoundsU64 {
    pub value: u64,
    pub min: u64,
    pub max: u64,
}

impl<const MIN: u64, const MAX: u64> BoundedU64<MIN, MAX> {
    /// The smallest value, `MIN`.
    pub const SMALLEST: Self = Self::from_constant(MIN);
    /// The largest value, `MAX`.
    pub const LARGEST: Self = Self::from_constant(MAX);

    /// A constant value. Use it only in a `const` item: a value outside the
    /// bounds then fails the build. Called at run time, it panics instead.
    pub const fn from_constant(value: u64) -> Self {
        assert!(
            MIN <= value && value <= MAX,
            "a bounded constant is outside its bounds"
        );
        Self(value)
    }

    /// The number.
    pub const fn get(self) -> u64 {
        self.0
    }
}

impl<const MIN: u64, const MAX: u64> TryFrom<u64> for BoundedU64<MIN, MAX> {
    type Error = OutOfBoundsU64;

    fn try_from(value: u64) -> Result<Self, OutOfBoundsU64> {
        match (MIN..=MAX).contains(&value) {
            true => Ok(Self(value)),
            false => Err(OutOfBoundsU64 {
                value,
                min: MIN,
                max: MAX,
            }),
        }
    }
}

impl<const MIN: u64, const MAX: u64> From<BoundedU64<MIN, MAX>> for u64 {
    fn from(bounded: BoundedU64<MIN, MAX>) -> Self {
        bounded.0
    }
}

/// A count whose smallest value is 1 is never 0.
impl<const MAX: u64> From<BoundedU64<1, MAX>> for NonZeroU64 {
    fn from(bounded: BoundedU64<1, MAX>) -> Self {
        NonZeroU64::MIN.saturating_add(bounded.0 - 1)
    }
}

impl<const MIN: u64, const MAX: u64> Serialize for BoundedU64<MIN, MAX> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_u64(self.0)
    }
}

impl<'de, const MIN: u64, const MAX: u64> Deserialize<'de> for BoundedU64<MIN, MAX> {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = u64::deserialize(deserializer)?;
        Self::try_from(value).map_err(D::Error::custom)
    }
}

/// The largest positive batch size accepted by maintenance pass SQL (`int4`).
pub const MAX_PASS_BATCH_SIZE: u32 = i32::MAX as u32;

/// A positive bounded batch size (`1..=i32::MAX`) for maintenance passes.
/// Only compile-time constants and checked boundary conversions build one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct PassBatchSize(BoundedU32<1, MAX_PASS_BATCH_SIZE>);

impl PassBatchSize {
    /// A compile-time constant batch size (panics at runtime if outside `1..=i32::MAX`).
    pub const fn from_constant(value: u32) -> Self {
        Self(BoundedU32::from_constant(value))
    }

    /// The batch size as `u32`.
    pub const fn get(self) -> u32 {
        self.0.get()
    }

    /// The batch size as PostgreSQL `int4` (`i32`), guaranteed `>= 1`.
    pub const fn as_i32(self) -> i32 {
        self.0.get() as i32
    }
}

impl TryFrom<u32> for PassBatchSize {
    type Error = OutOfBounds;

    fn try_from(value: u32) -> Result<Self, OutOfBounds> {
        BoundedU32::try_from(value).map(Self)
    }
}

impl TryFrom<i32> for PassBatchSize {
    type Error = OutOfBoundsU64;

    fn try_from(value: i32) -> Result<Self, OutOfBoundsU64> {
        if value < 1 {
            return Err(OutOfBoundsU64 {
                value: 0,
                min: 1,
                max: u64::from(MAX_PASS_BATCH_SIZE),
            });
        }
        Ok(Self(BoundedU32::from_constant(value as u32)))
    }
}

/// The largest positive claim limit accepted by claim pass SQL (`int4`).
pub const MAX_CLAIM_LIMIT: u32 = i32::MAX as u32;

/// A positive bounded claim limit (`1..=i32::MAX`).
/// Refused at the config boundary when 0 or above `i32::MAX`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ClaimLimit(BoundedU32<1, MAX_CLAIM_LIMIT>);

impl ClaimLimit {
    /// A compile-time constant claim limit (panics at runtime if outside `1..=i32::MAX`).
    pub const fn from_constant(value: u32) -> Self {
        Self(BoundedU32::from_constant(value))
    }

    /// The claim limit as `usize`, guaranteed `1..=i32::MAX`.
    pub const fn get(self) -> usize {
        self.0.get() as usize
    }

    /// The claim limit as PostgreSQL `int4` (`i32`), guaranteed `>= 1`.
    pub const fn as_i32(self) -> i32 {
        self.0.get() as i32
    }

    /// The smaller of `self` and `other` (still guaranteed `1..=i32::MAX`).
    pub const fn min_usize(self, other: std::num::NonZeroUsize) -> Self {
        let cap = other.get();
        let own = self.0.get() as usize;
        if cap < own {
            Self(BoundedU32::from_constant(cap as u32))
        } else {
            self
        }
    }
}

impl TryFrom<u32> for ClaimLimit {
    type Error = OutOfBounds;

    fn try_from(value: u32) -> Result<Self, OutOfBounds> {
        BoundedU32::try_from(value).map(Self)
    }
}

impl TryFrom<usize> for ClaimLimit {
    type Error = OutOfBoundsU64;

    fn try_from(value: usize) -> Result<Self, OutOfBoundsU64> {
        let as_u64 = value as u64;
        if as_u64 < 1 || as_u64 > u64::from(MAX_CLAIM_LIMIT) {
            return Err(OutOfBoundsU64 {
                value: as_u64,
                min: 1,
                max: u64::from(MAX_CLAIM_LIMIT),
            });
        }
        Ok(Self(BoundedU32::from_constant(value as u32)))
    }
}

impl TryFrom<u64> for ClaimLimit {
    type Error = OutOfBoundsU64;

    fn try_from(value: u64) -> Result<Self, OutOfBoundsU64> {
        if value < 1 || value > u64::from(MAX_CLAIM_LIMIT) {
            return Err(OutOfBoundsU64 {
                value,
                min: 1,
                max: u64::from(MAX_CLAIM_LIMIT),
            });
        }
        Ok(Self(BoundedU32::from_constant(value as u32)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    type OneToThree = BoundedU32<1, 3>;

    #[test]
    fn a_value_inside_the_bounds_is_kept() {
        for value in 1..=3 {
            let bounded = OneToThree::try_from(value).expect("inside the bounds");
            assert_eq!(bounded.get(), value);
        }
    }

    #[test]
    fn a_value_outside_the_bounds_is_refused_with_them() {
        for value in [0, 4] {
            assert_eq!(
                OneToThree::try_from(value),
                Err(OutOfBounds {
                    value,
                    min: 1,
                    max: 3
                }),
            );
        }
    }

    #[test]
    fn the_parser_refuses_a_value_outside_the_bounds() {
        let error = serde_json::from_str::<OneToThree>("4").expect_err("4 is outside the bounds");
        assert!(error.to_string().contains("4 is outside 1..=3"), "{error}");
        assert!(serde_json::from_str::<OneToThree>("-1").is_err());
        assert_eq!(
            serde_json::from_str::<OneToThree>("2").expect("2 is inside the bounds"),
            OneToThree::from_constant(2),
        );
    }

    #[test]
    fn a_count_from_one_converts_to_a_non_zero_number() {
        assert_eq!(NonZeroU32::from(OneToThree::SMALLEST).get(), 1);
        assert_eq!(NonZeroU32::from(OneToThree::LARGEST).get(), 3);
    }

    #[test]
    fn pass_batch_size_refuses_zero_and_negative_and_accepts_positive_bounds() {
        assert!(PassBatchSize::try_from(0_i32).is_err());
        assert!(PassBatchSize::try_from(-5_i32).is_err());
        assert!(PassBatchSize::try_from(0_u32).is_err());
        assert!(PassBatchSize::try_from(MAX_PASS_BATCH_SIZE + 1).is_err());
        assert!(serde_json::from_str::<PassBatchSize>("0").is_err());
        assert!(serde_json::from_str::<PassBatchSize>("-1").is_err());
        assert_eq!(PassBatchSize::try_from(1_i32).expect("1").as_i32(), 1);
        assert_eq!(
            PassBatchSize::try_from(i32::MAX).expect("max").as_i32(),
            i32::MAX
        );
    }

    #[test]
    fn claim_limit_refuses_zero_and_values_above_i32_max() {
        assert!(ClaimLimit::try_from(0_usize).is_err());
        assert!(ClaimLimit::try_from(i32::MAX as usize + 1).is_err());
        assert!(ClaimLimit::try_from(usize::MAX).is_err());
        assert!(ClaimLimit::try_from(0_u32).is_err());
        assert!(ClaimLimit::try_from(MAX_CLAIM_LIMIT + 1).is_err());
        assert!(serde_json::from_str::<ClaimLimit>("0").is_err());
        assert!(serde_json::from_str::<ClaimLimit>("2147483648").is_err());
        assert_eq!(ClaimLimit::try_from(1_usize).expect("1").as_i32(), 1);
        assert_eq!(
            ClaimLimit::try_from(i32::MAX as usize)
                .expect("max")
                .as_i32(),
            i32::MAX
        );
    }
}
