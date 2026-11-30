//! What the workers of an app do while the database is away: the declared
//! outage tolerance, its bounded values and its refusals.
//!
//! - [`OutageTolerance`] is declared once per app, with no default:
//!   [`OutageTolerance::None`] (the worker holds no result through an outage)
//!   or [`OutageTolerance::Tolerate`] (the worker rides through an outage of
//!   `duration` and holds finished results up to `held_results_budget`
//!   bytes).
//! - A worker profile may replace the budget ([`HeldResultsBudgetOverride`]).
//!   [`ResolvedHeldResults`] is the budget of one worker after both values
//!   are read.
//! - The values are built only by their constructors, which refuse a value
//!   outside its bound with [`OutageToleranceInvalid`]. The JSON form
//!   reads through the same constructors.
//!
//! The derivation of the regain bound from the duration, and the checks
//! against the fail-closed window, are in [`crate::worker::liveness`].

use std::time::Duration;

use serde::{Deserialize, Serialize};

use super::no_member_after_the_tag;
use super::recovery::{FAIL_CLOSED_WINDOW_DIVISOR, RUNNING_STALE_THRESHOLD_MAX_MS};
use crate::manifest_schema::{IntBound, ManifestValue, ValueType};

const BYTES_PER_KIBIBYTE: u64 = 1_024;
const BYTES_PER_MEBIBYTE: u64 = 1_024 * BYTES_PER_KIBIBYTE;
const BYTES_PER_GIBIBYTE: u64 = 1_024 * BYTES_PER_MEBIBYTE;

/// The largest `held_results_budget`: 16 GiB. The bound refuses a value
/// typed in the wrong unit (bytes for mebibytes). It does not describe any
/// host.
pub const HELD_RESULTS_BUDGET_MAX_BYTES: u64 = 16 * BYTES_PER_GIBIBYTE;

/// The longest outage duration, in milliseconds: the largest fail-closed
/// window, `running_stale_threshold_ms` at its maximum divided by
/// [`FAIL_CLOSED_WINDOW_DIVISOR`].
pub const OUTAGE_DURATION_MAX_MS: u64 = RUNNING_STALE_THRESHOLD_MAX_MS / FAIL_CLOSED_WINDOW_DIVISOR;

/// A count of whole bytes. Any `u64` is a size; the budget types bound it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ByteSize(u64);

impl ByteSize {
    /// `count` bytes.
    pub const fn from_bytes(count: u64) -> Self {
        Self(count)
    }

    /// `count` kibibytes (1,024 bytes). A count whose size does not fit in a
    /// `u64` gives `u64::MAX`, which every budget bound refuses.
    pub const fn from_kibibytes(count: u64) -> Self {
        Self(count.saturating_mul(BYTES_PER_KIBIBYTE))
    }

    /// `count` mebibytes (1,048,576 bytes), saturating as
    /// [`ByteSize::from_kibibytes`].
    pub const fn from_mebibytes(count: u64) -> Self {
        Self(count.saturating_mul(BYTES_PER_MEBIBYTE))
    }

    /// `count` gibibytes (1,073,741,824 bytes), saturating as
    /// [`ByteSize::from_kibibytes`].
    pub const fn from_gibibytes(count: u64) -> Self {
        Self(count.saturating_mul(BYTES_PER_GIBIBYTE))
    }

    /// The size in whole bytes.
    pub const fn size_bytes(self) -> u64 {
        self.0
    }
}

/// An outage duration or a held results budget outside its bound. Nothing
/// was built.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum OutageToleranceInvalid {
    /// The duration is zero. `tolerate` takes a duration above zero.
    #[error(
        "the outage duration is {value_ms} ms; a duration must be at least 1 ms. \
         Use OutageTolerance::none() for no tolerance"
    )]
    DurationNotPositive { value_ms: u64 },
    /// The duration has a part below one millisecond.
    #[error(
        "the outage duration {value:?} is not a whole number of milliseconds; \
         give whole milliseconds"
    )]
    DurationNotWholeMilliseconds { value: Duration },
    /// The duration is above the longest fail-closed window.
    #[error(
        "the outage duration is {value_ms} ms; the most is {maximum_ms} ms, half of the \
         largest running_stale_threshold_ms"
    )]
    DurationAboveMaximum { value_ms: u64, maximum_ms: u64 },
    /// The budget is zero bytes.
    #[error(
        "the held results budget is 0 bytes; a budget must be at least 1 byte. \
         Use OutageTolerance::none() to hold no result"
    )]
    BudgetNotPositive,
    /// The budget is above [`HELD_RESULTS_BUDGET_MAX_BYTES`].
    #[error(
        "the held results budget is {value_bytes} bytes; the most is {maximum_bytes} bytes \
         (check the unit: bytes, kibibytes, mebibytes or gibibytes)"
    )]
    BudgetAboveMaximum {
        value_bytes: u64,
        maximum_bytes: u64,
    },
}

/// An outage duration: whole milliseconds, 1 to [`OUTAGE_DURATION_MAX_MS`].
/// Built only by [`OutageDuration::from_millis`] and
/// [`OutageDuration::from_duration`]. The JSON form is the number of
/// milliseconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct OutageDuration(Duration);

impl OutageDuration {
    /// The duration of `value` milliseconds.
    ///
    /// Errors: [`OutageToleranceInvalid::DurationNotPositive`],
    /// [`OutageToleranceInvalid::DurationAboveMaximum`].
    pub fn from_millis(value: u64) -> Result<Self, OutageToleranceInvalid> {
        match value {
            0 => Err(OutageToleranceInvalid::DurationNotPositive { value_ms: value }),
            1..=OUTAGE_DURATION_MAX_MS => Ok(Self(Duration::from_millis(value))),
            _ => Err(OutageToleranceInvalid::DurationAboveMaximum {
                value_ms: value,
                maximum_ms: OUTAGE_DURATION_MAX_MS,
            }),
        }
    }

    /// The duration of `value`.
    ///
    /// Errors: [`OutageToleranceInvalid::DurationNotWholeMilliseconds`] for
    /// a part below one millisecond, then the refusals of
    /// [`OutageDuration::from_millis`].
    pub fn from_duration(value: Duration) -> Result<Self, OutageToleranceInvalid> {
        match value.subsec_nanos() % NANOS_PER_MILLISECOND {
            0 => {}
            _ => return Err(OutageToleranceInvalid::DurationNotWholeMilliseconds { value }),
        }
        let milliseconds = u64::try_from(value.as_millis()).unwrap_or(u64::MAX);
        Self::from_millis(milliseconds)
    }

    /// The duration.
    pub const fn get(self) -> Duration {
        self.0
    }

    /// The duration in whole milliseconds.
    pub fn millis(self) -> u64 {
        u64::try_from(self.0.as_millis()).unwrap_or(u64::MAX)
    }
}

const NANOS_PER_MILLISECOND: u32 = 1_000_000;

impl TryFrom<u64> for OutageDuration {
    type Error = OutageToleranceInvalid;

    fn try_from(value: u64) -> Result<Self, Self::Error> {
        Self::from_millis(value)
    }
}

impl From<OutageDuration> for u64 {
    fn from(duration: OutageDuration) -> Self {
        duration.millis()
    }
}

impl Serialize for OutageDuration {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_u64(self.millis())
    }
}

impl<'de> Deserialize<'de> for OutageDuration {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = u64::deserialize(deserializer)?;
        Self::from_millis(value).map_err(serde::de::Error::custom)
    }
}

impl ManifestValue for OutageDuration {
    const VALUE_TYPE: ValueType = ValueType::Int(IntBound {
        name: "OUTAGE_DURATION_MS",
        min: 1,
        max: OUTAGE_DURATION_MAX_MS,
    });
}

/// A held results budget: bytes, 1 to [`HELD_RESULTS_BUDGET_MAX_BYTES`]. Built
/// only by [`HeldResultsBudget::new`]. The JSON form is the number of bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct HeldResultsBudget(ByteSize);

impl HeldResultsBudget {
    /// The budget of `size`.
    ///
    /// Errors: [`OutageToleranceInvalid::BudgetNotPositive`],
    /// [`OutageToleranceInvalid::BudgetAboveMaximum`].
    pub fn new(size: ByteSize) -> Result<Self, OutageToleranceInvalid> {
        match size.size_bytes() {
            0 => Err(OutageToleranceInvalid::BudgetNotPositive),
            1..=HELD_RESULTS_BUDGET_MAX_BYTES => Ok(Self(size)),
            value_bytes => Err(OutageToleranceInvalid::BudgetAboveMaximum {
                value_bytes,
                maximum_bytes: HELD_RESULTS_BUDGET_MAX_BYTES,
            }),
        }
    }

    /// The budget in bytes.
    pub const fn size(self) -> ByteSize {
        self.0
    }
}

impl TryFrom<u64> for HeldResultsBudget {
    type Error = OutageToleranceInvalid;

    fn try_from(bytes: u64) -> Result<Self, Self::Error> {
        Self::new(ByteSize::from_bytes(bytes))
    }
}

impl From<HeldResultsBudget> for u64 {
    fn from(budget: HeldResultsBudget) -> Self {
        budget.0.size_bytes()
    }
}

impl Serialize for HeldResultsBudget {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_u64(self.0.size_bytes())
    }
}

impl<'de> Deserialize<'de> for HeldResultsBudget {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let bytes = u64::deserialize(deserializer)?;
        Self::try_from(bytes).map_err(serde::de::Error::custom)
    }
}

impl ManifestValue for HeldResultsBudget {
    const VALUE_TYPE: ValueType = ValueType::Int(IntBound {
        name: "HELD_RESULTS_BUDGET_BYTES",
        min: 1,
        max: HELD_RESULTS_BUDGET_MAX_BYTES,
    });
}

/// What the workers of an app do while the database is away. Declared once
/// per app, with no default.
///
/// The JSON form is `{"kind": "tolerate", "duration_ms": 60000,
/// "held_results_budget_bytes": 268435456}` or `{"kind": "none"}`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum OutageTolerance {
    /// The worker rides through an outage of `duration` and holds finished
    /// results up to `held_results_budget` bytes.
    Tolerate {
        #[serde(rename = "duration_ms")]
        duration: OutageDuration,
        #[serde(rename = "held_results_budget_bytes")]
        held_results_budget: HeldResultsBudget,
    },
    /// The worker holds no result through an outage, and no budget exists.
    /// The outage duration of every derivation is zero.
    #[serde(deserialize_with = "no_member_after_the_tag")]
    None,
}

impl OutageTolerance {
    /// No tolerance: no held results and no budget.
    pub const fn none() -> Self {
        Self::None
    }

    /// A tolerance of `duration` with `held_results_budget`. Both values are
    /// required together.
    ///
    /// Errors: the refusals of [`OutageDuration::from_duration`] and of
    /// [`HeldResultsBudget::new`]; the duration is checked first.
    pub fn tolerate(
        duration: Duration,
        held_results_budget: ByteSize,
    ) -> Result<Self, OutageToleranceInvalid> {
        let duration = OutageDuration::from_duration(duration)?;
        let held_results_budget = HeldResultsBudget::new(held_results_budget)?;
        Ok(Self::Tolerate {
            duration,
            held_results_budget,
        })
    }

    /// The outage duration `T` of the derivations: zero for
    /// [`OutageTolerance::None`].
    pub fn outage(self) -> Duration {
        match self {
            Self::Tolerate { duration, .. } => duration.get(),
            Self::None => Duration::ZERO,
        }
    }
}

/// The replacement that a worker profile gives for the app's held results
/// budget. The JSON form is a number of bytes for
/// [`HeldResultsBudgetOverride::Budget`] and `null` for
/// [`HeldResultsBudgetOverride::NoOverride`], as the config form of the
/// profile writes it (`Option<ByteSize>`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum HeldResultsBudgetOverride {
    /// The workers of the profile hold at most this budget.
    Budget { bytes: HeldResultsBudget },
    /// The profile keeps the app's budget.
    #[default]
    NoOverride,
}

impl Serialize for HeldResultsBudgetOverride {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Budget { bytes } => serializer.serialize_u64(bytes.size().size_bytes()),
            Self::NoOverride => serializer.serialize_none(),
        }
    }
}

impl<'de> Deserialize<'de> for HeldResultsBudgetOverride {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        match Option::<u64>::deserialize(deserializer)? {
            None => Ok(Self::NoOverride),
            Some(bytes) => HeldResultsBudget::try_from(bytes)
                .map(|bytes| Self::Budget { bytes })
                .map_err(serde::de::Error::custom),
        }
    }
}

/// The held results budget of one worker, after the app's tolerance and the
/// profile's override are read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResolvedHeldResults {
    /// The worker holds no result through an outage.
    NotHeld,
    /// The worker holds at most this budget of results.
    Budget(HeldResultsBudget),
}

/// The term that sets the largest outage duration of a worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutageLimit {
    /// A heartbeat attempt in flight and one retry wait fit in the window
    /// beside the outage.
    BeatWindow,
    /// The regain bound, the outage plus the regain overhead, does not
    /// exceed the window.
    RegainWithinWindow,
}

impl OutageLimit {
    /// The term in words, for a refusal text.
    pub const fn describe(self) -> &'static str {
        match self {
            Self::BeatWindow => {
                "a heartbeat attempt in flight and one retry wait must fit in the fail-closed \
                 window beside the outage"
            }
            Self::RegainWithinWindow => {
                "the outage plus the regain overhead of the liveness lock must not exceed the \
                 fail-closed window"
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn byte_size_units_multiply_by_powers_of_1024() {
        assert_eq!(ByteSize::from_bytes(7).size_bytes(), 7);
        assert_eq!(ByteSize::from_kibibytes(2).size_bytes(), 2_048);
        assert_eq!(ByteSize::from_mebibytes(3).size_bytes(), 3_145_728);
        assert_eq!(ByteSize::from_gibibytes(1).size_bytes(), 1_073_741_824);
    }

    #[test]
    fn byte_size_saturates_and_the_budget_refuses_it() {
        let size = ByteSize::from_gibibytes(u64::MAX);
        assert_eq!(size.size_bytes(), u64::MAX);
        assert!(matches!(
            HeldResultsBudget::new(size),
            Err(OutageToleranceInvalid::BudgetAboveMaximum { .. })
        ));
    }

    #[test]
    fn a_duration_takes_whole_milliseconds_from_one_to_the_maximum() {
        assert_eq!(OutageDuration::from_millis(1).unwrap().millis(), 1);
        assert_eq!(
            OutageDuration::from_millis(OUTAGE_DURATION_MAX_MS)
                .unwrap()
                .millis(),
            OUTAGE_DURATION_MAX_MS,
        );
        assert_eq!(OUTAGE_DURATION_MAX_MS, 3_600_000);
    }

    #[test]
    fn a_zero_duration_is_refused_and_points_to_none() {
        let refused = OutageDuration::from_millis(0).unwrap_err();
        assert_eq!(
            refused,
            OutageToleranceInvalid::DurationNotPositive { value_ms: 0 }
        );
        assert!(refused.to_string().contains("none()"));
    }

    #[test]
    fn a_duration_with_microseconds_is_refused() {
        let value = Duration::from_micros(1_500);
        assert_eq!(
            OutageDuration::from_duration(value).unwrap_err(),
            OutageToleranceInvalid::DurationNotWholeMilliseconds { value },
        );
    }

    #[test]
    fn a_duration_above_the_maximum_is_refused_with_the_maximum() {
        assert_eq!(
            OutageDuration::from_millis(OUTAGE_DURATION_MAX_MS + 1).unwrap_err(),
            OutageToleranceInvalid::DurationAboveMaximum {
                value_ms: OUTAGE_DURATION_MAX_MS + 1,
                maximum_ms: OUTAGE_DURATION_MAX_MS,
            },
        );
    }

    #[test]
    fn a_zero_budget_is_refused_and_points_to_none() {
        let refused = HeldResultsBudget::new(ByteSize::from_bytes(0)).unwrap_err();
        assert_eq!(refused, OutageToleranceInvalid::BudgetNotPositive);
        assert!(refused.to_string().contains("none()"));
    }

    #[test]
    fn a_budget_takes_one_byte_up_to_the_maximum() {
        assert!(HeldResultsBudget::new(ByteSize::from_bytes(1)).is_ok());
        assert!(
            HeldResultsBudget::new(ByteSize::from_bytes(HELD_RESULTS_BUDGET_MAX_BYTES)).is_ok()
        );
        assert_eq!(
            HeldResultsBudget::new(ByteSize::from_bytes(HELD_RESULTS_BUDGET_MAX_BYTES + 1))
                .unwrap_err(),
            OutageToleranceInvalid::BudgetAboveMaximum {
                value_bytes: HELD_RESULTS_BUDGET_MAX_BYTES + 1,
                maximum_bytes: HELD_RESULTS_BUDGET_MAX_BYTES,
            },
        );
    }

    #[test]
    fn tolerate_takes_both_values_and_checks_the_duration_first() {
        let built =
            OutageTolerance::tolerate(Duration::from_secs(60), ByteSize::from_mebibytes(256))
                .unwrap();
        assert_eq!(built.outage(), Duration::from_secs(60));
        assert_eq!(
            OutageTolerance::tolerate(Duration::ZERO, ByteSize::from_bytes(0)).unwrap_err(),
            OutageToleranceInvalid::DurationNotPositive { value_ms: 0 },
        );
        assert_eq!(
            OutageTolerance::tolerate(Duration::from_secs(1), ByteSize::from_bytes(0)).unwrap_err(),
            OutageToleranceInvalid::BudgetNotPositive,
        );
    }

    #[test]
    fn none_has_an_outage_of_zero() {
        assert_eq!(OutageTolerance::none().outage(), Duration::ZERO);
    }

    #[test]
    fn the_json_form_round_trips_both_variants() {
        let tolerate =
            OutageTolerance::tolerate(Duration::from_secs(60), ByteSize::from_mebibytes(256))
                .unwrap();
        let text = serde_json::to_string(&tolerate).unwrap();
        assert_eq!(
            text,
            r#"{"kind":"tolerate","duration_ms":60000,"held_results_budget_bytes":268435456}"#,
        );
        assert_eq!(
            serde_json::from_str::<OutageTolerance>(&text).unwrap(),
            tolerate
        );
        let none = serde_json::to_string(&OutageTolerance::none()).unwrap();
        assert_eq!(none, r#"{"kind":"none"}"#);
        assert_eq!(
            serde_json::from_str::<OutageTolerance>(&none).unwrap(),
            OutageTolerance::None
        );
    }

    #[test]
    fn the_json_form_refuses_a_member_after_none_and_an_out_of_bound_value() {
        assert!(
            serde_json::from_str::<OutageTolerance>(r#"{"kind":"none","duration_ms":1}"#).is_err()
        );
        assert!(serde_json::from_str::<OutageTolerance>(
            r#"{"kind":"tolerate","duration_ms":0,"held_results_budget_bytes":1}"#
        )
        .is_err());
        assert!(serde_json::from_str::<OutageTolerance>(
            r#"{"kind":"tolerate","duration_ms":1,"held_results_budget_bytes":0}"#
        )
        .is_err());
        assert!(
            serde_json::from_str::<OutageTolerance>(r#"{"kind":"tolerate","duration_ms":1}"#)
                .is_err()
        );
    }
}

#[cfg(test)]
mod override_tests {
    use super::*;

    #[test]
    fn the_override_json_form_is_a_number_of_bytes_or_null() {
        let budget = HeldResultsBudgetOverride::Budget {
            bytes: HeldResultsBudget::new(ByteSize::from_mebibytes(64))
                .expect("64 MiB is inside the bound"),
        };
        assert_eq!(serde_json::to_string(&budget).unwrap(), "67108864");
        assert_eq!(
            serde_json::to_string(&HeldResultsBudgetOverride::NoOverride).unwrap(),
            "null"
        );
        assert_eq!(
            serde_json::from_str::<HeldResultsBudgetOverride>("67108864").unwrap(),
            budget
        );
        assert_eq!(
            serde_json::from_str::<HeldResultsBudgetOverride>("null").unwrap(),
            HeldResultsBudgetOverride::NoOverride
        );
        assert!(serde_json::from_str::<HeldResultsBudgetOverride>("0").is_err());
    }
}
