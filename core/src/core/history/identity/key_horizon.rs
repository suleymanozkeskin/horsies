//! The key horizon: how long an idempotency key holds a task after the end
//! of that task.
//!
//! - [`KeyHorizon`] is one horizon: whole microseconds, 1 µs to
//!   [`KEY_HORIZON_MAX_DAYS`] days. Only its constructors build it.
//! - A horizon is declared at three levels: the app (required), the task
//!   and the key (both optional). [`EffectiveKeyHorizon::resolve`] takes the
//!   key's horizon, else the task's, else the app's, and keeps the level it
//!   came from. A send carries the resolved horizon ([`SendKey`]).
//! - The cap is the retention period of the send's class
//!   ([`retention_cap`]): after the history record is gone, a replay would
//!   name a task that cannot be read. [`check_key_horizon`] refuses a horizon
//!   above it with [`KeyHorizonAboveRetention`].
//! - The database measures the horizon on its own clock: a reservation ends
//!   `reservation_window` after the end of its task, and the claim function
//!   refuses a window above [`KEY_HORIZON_MAX_DAYS`] days.

use std::fmt;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::core::config::retention::EnqueueRetention;
use crate::core::error::{EngineErrorCode, PerennialError};
use crate::manifest_schema::{IntBound, ManifestValue, ValueType};

const MICROS_PER_SECOND: u64 = 1_000_000;
const MICROS_PER_MINUTE: u64 = 60 * MICROS_PER_SECOND;
const MICROS_PER_HOUR: u64 = 60 * MICROS_PER_MINUTE;
const MICROS_PER_DAY: u64 = 24 * MICROS_PER_HOUR;
const NANOS_PER_MICRO: u32 = 1_000;

/// The longest legacy manifest key horizon, in days (30 days).
pub const KEY_HORIZON_MAX_DAYS: u16 = 30;

/// The shortest key horizon, in microseconds: the resolution of the stored
/// `interval`.
pub const KEY_HORIZON_MIN_MICROS: u64 = 1;

/// [`KEY_HORIZON_MAX_DAYS`] in microseconds.
pub const KEY_HORIZON_MAX_MICROS: u64 = KEY_HORIZON_MAX_DAYS as u64 * MICROS_PER_DAY;

// The statement binds the horizon as an `i64` count of microseconds.
const _: () = assert!(KEY_HORIZON_MAX_MICROS <= i64::MAX as u64);

/// A key horizon outside its bound. Nothing was built.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum KeyHorizonInvalid {
    /// The horizon is zero.
    #[error("the key horizon is 0; a horizon is at least 1 microsecond")]
    NotPositive,
    /// The horizon has a part below one microsecond, the resolution of the
    /// stored `interval`.
    #[error("the key horizon {value:?} is not a whole number of microseconds")]
    NotWholeMicroseconds { value: Duration },
    /// The horizon is above [`KEY_HORIZON_MAX_DAYS`] days.
    /// `value_micros` is `u64::MAX` when the value does not fit a `u64` count
    /// of microseconds.
    #[error(
        "the key horizon is {value_micros} microseconds; the most is {KEY_HORIZON_MAX_DAYS} days \
         ({KEY_HORIZON_MAX_MICROS} microseconds)"
    )]
    AboveMaximum { value_micros: u64 },
}

impl KeyHorizonInvalid {
    /// The startup error of the refusal of a horizon declared at `level`
    /// (code `KEY_HORIZON_INVALID`). Pure.
    pub(crate) fn to_perennial_error(self, level: &str) -> PerennialError {
        PerennialError::new(format!("{level}: {self}"))
            .with_code(EngineErrorCode::KeyHorizonInvalid)
            .with_help(format!(
                "declare a key horizon from 1 microsecond to {KEY_HORIZON_MAX_DAYS} days"
            ))
    }
}

impl From<KeyHorizonInvalid> for PerennialError {
    /// The startup error of a refused horizon (code `KEY_HORIZON_INVALID`),
    /// so a constructor's refusal can end an app build with `?`.
    fn from(refused: KeyHorizonInvalid) -> Self {
        refused.to_perennial_error("idempotency key horizon")
    }
}

/// How long an idempotency key holds its task after the end of that task:
/// whole microseconds, [`KEY_HORIZON_MIN_MICROS`] to
/// [`KEY_HORIZON_MAX_MICROS`]. Frozen. The JSON form is the number of
/// microseconds, read through [`KeyHorizon::from_micros`]; a refused value
/// names `KEY_HORIZON_INVALID`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct KeyHorizon(u64);

impl KeyHorizon {
    /// The horizon of `count` microseconds.
    ///
    /// Errors: [`KeyHorizonInvalid::NotPositive`],
    /// [`KeyHorizonInvalid::AboveMaximum`].
    pub const fn from_micros(count: u64) -> Result<Self, KeyHorizonInvalid> {
        match count {
            0 => Err(KeyHorizonInvalid::NotPositive),
            KEY_HORIZON_MIN_MICROS..=KEY_HORIZON_MAX_MICROS => Ok(Self(count)),
            _ => Err(KeyHorizonInvalid::AboveMaximum {
                value_micros: count,
            }),
        }
    }

    /// The horizon of `count` seconds. A count whose microseconds do not
    /// fit a `u64` is [`KeyHorizonInvalid::AboveMaximum`].
    ///
    /// Errors: as [`KeyHorizon::from_micros`].
    pub const fn from_seconds(count: u64) -> Result<Self, KeyHorizonInvalid> {
        Self::from_micros(count.saturating_mul(MICROS_PER_SECOND))
    }

    /// The horizon of `count` minutes, as [`KeyHorizon::from_seconds`].
    ///
    /// Errors: as [`KeyHorizon::from_micros`].
    pub const fn from_minutes(count: u64) -> Result<Self, KeyHorizonInvalid> {
        Self::from_micros(count.saturating_mul(MICROS_PER_MINUTE))
    }

    /// The horizon of `count` hours, as [`KeyHorizon::from_seconds`].
    ///
    /// Errors: as [`KeyHorizon::from_micros`].
    pub const fn from_hours(count: u64) -> Result<Self, KeyHorizonInvalid> {
        Self::from_micros(count.saturating_mul(MICROS_PER_HOUR))
    }

    /// The horizon of `count` days of 24 hours, as
    /// [`KeyHorizon::from_seconds`].
    ///
    /// Errors: as [`KeyHorizon::from_micros`].
    pub const fn from_days(count: u64) -> Result<Self, KeyHorizonInvalid> {
        Self::from_micros(count.saturating_mul(MICROS_PER_DAY))
    }

    /// The horizon of `value`.
    ///
    /// Errors: [`KeyHorizonInvalid::NotWholeMicroseconds`] for a part below
    /// one microsecond, then the refusals of [`KeyHorizon::from_micros`].
    pub const fn from_duration(value: Duration) -> Result<Self, KeyHorizonInvalid> {
        if !value.subsec_nanos().is_multiple_of(NANOS_PER_MICRO) {
            return Err(KeyHorizonInvalid::NotWholeMicroseconds { value });
        }
        let micros = value.as_micros();
        match micros > u64::MAX as u128 {
            true => Err(KeyHorizonInvalid::AboveMaximum {
                value_micros: u64::MAX,
            }),
            false => Self::from_micros(micros as u64),
        }
    }

    /// The horizon in whole microseconds.
    pub const fn micros(self) -> u64 {
        self.0
    }

    /// The horizon as a duration.
    pub const fn as_duration(self) -> Duration {
        Duration::from_micros(self.0)
    }

    /// The horizon as the microseconds that the statement binds.
    pub(crate) const fn micros_as_i64(self) -> i64 {
        // The const assertion on KEY_HORIZON_MAX_MICROS keeps the cast exact.
        self.0 as i64
    }
}

impl fmt::Display for KeyHorizon {
    /// The horizon in the largest whole unit: days, hours, minutes, seconds
    /// or microseconds.
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let micros = self.0;
        let units = [
            (MICROS_PER_DAY, "d"),
            (MICROS_PER_HOUR, "h"),
            (MICROS_PER_MINUTE, "min"),
            (MICROS_PER_SECOND, "s"),
        ];
        for (size, unit) in units {
            if micros.is_multiple_of(size) {
                return write!(formatter, "{} {unit}", micros / size);
            }
        }
        write!(formatter, "{micros} µs")
    }
}

impl Serialize for KeyHorizon {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_u64(self.0)
    }
}

impl<'de> Deserialize<'de> for KeyHorizon {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let micros = u64::deserialize(deserializer)?;
        Self::from_micros(micros).map_err(|refused| {
            serde::de::Error::custom(format!(
                "KEY_HORIZON_INVALID ({}): {refused}",
                EngineErrorCode::KeyHorizonInvalid
            ))
        })
    }
}

impl ManifestValue for KeyHorizon {
    const VALUE_TYPE: ValueType = ValueType::Int(IntBound {
        name: "KEY_HORIZON_MICROS",
        min: KEY_HORIZON_MIN_MICROS,
        max: KEY_HORIZON_MAX_MICROS,
    });
}

/// The level that declared the horizon of a send.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum KeyHorizonSource {
    /// `AppConfig.idempotency_key_horizon`.
    App,
    /// The task declaration.
    Task,
    /// The key of the send.
    Key,
}

impl KeyHorizonSource {
    /// The level as one word, for messages and `check`.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::App => "app",
            Self::Task => "task",
            Self::Key => "key",
        }
    }
}

/// The horizon of one keyed send and the level that declared it. Frozen.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct EffectiveKeyHorizon {
    horizon: KeyHorizon,
    source: KeyHorizonSource,
}

impl EffectiveKeyHorizon {
    /// The horizon of a send: the key's, else the task's, else the app's.
    /// `task` and `key` are `None` when that level declares no horizon.
    /// Pure.
    pub const fn resolve(
        app: KeyHorizon,
        task: Option<KeyHorizon>,
        key: Option<KeyHorizon>,
    ) -> Self {
        match (key, task) {
            (Some(horizon), _) => Self {
                horizon,
                source: KeyHorizonSource::Key,
            },
            (None, Some(horizon)) => Self {
                horizon,
                source: KeyHorizonSource::Task,
            },
            (None, None) => Self {
                horizon: app,
                source: KeyHorizonSource::App,
            },
        }
    }

    pub const fn horizon(self) -> KeyHorizon {
        self.horizon
    }

    pub const fn source(self) -> KeyHorizonSource {
        self.source
    }
}

/// The key of one send: no key, or a key with its resolved horizon
/// ([`EffectiveKeyHorizon::horizon`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SendKey<'a> {
    Unkeyed,
    Keyed { key: &'a str, horizon: KeyHorizon },
}

impl<'a> SendKey<'a> {
    /// The key text, or `None` for no key.
    pub const fn text(self) -> Option<&'a str> {
        match self {
            Self::Unkeyed => None,
            Self::Keyed { key, .. } => Some(key),
        }
    }
}

/// The longest horizon that a send of `retention` may hold: the smaller of the
/// retention class period and [`KEY_HORIZON_MAX_DAYS`] days (the default period
/// for `Default`, [`KEY_HORIZON_MAX_DAYS`] for records kept forever). Pure.
pub fn retention_cap(retention: EnqueueRetention) -> KeyHorizon {
    let days = match retention {
        EnqueueRetention::Default => {
            let default_days = u16::try_from(crate::check::DEFAULT_DEFINITION_RETENTION_DAYS)
                .expect("DEFAULT_DEFINITION_RETENTION_DAYS fits in u16");
            default_days.min(KEY_HORIZON_MAX_DAYS)
        }
        EnqueueRetention::Period(days) => days.get().min(KEY_HORIZON_MAX_DAYS),
        EnqueueRetention::Forever => KEY_HORIZON_MAX_DAYS,
    };
    // Clamped to 1..=KEY_HORIZON_MAX_DAYS, inside the horizon bounds.
    KeyHorizon(u64::from(days) * MICROS_PER_DAY)
}

/// The key horizon of a send of task `task` is above the retention period
/// of its history record. Nothing was built or written.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error(
    "the key horizon of task '{task}' is {horizon}, above the retention of its history record, \
     {} ({}); after the record is gone a replay would name a task that cannot be read. \
     The horizon is the key's, else the task's, else the app's",
    retention.class_key(),
    retention_cap(*retention)
)]
pub struct KeyHorizonAboveRetention {
    pub task: String,
    pub horizon: KeyHorizon,
    pub retention: EnqueueRetention,
}

impl KeyHorizonAboveRetention {
    /// The startup error of the refusal of a horizon declared at `source`
    /// (code `KEY_HORIZON_ABOVE_RETENTION`). Pure.
    pub(crate) fn to_perennial_error(&self, source: KeyHorizonSource) -> PerennialError {
        PerennialError::new(self.to_string())
            .with_code(EngineErrorCode::KeyHorizonAboveRetention)
            .with_note(format!(
                "the horizon is declared at the {} level",
                source.as_str()
            ))
            .with_help(format!(
                "declare a key horizon of at most {}, or keep the task's history record longer \
                 (AppConfig.retention.queue_retention)",
                retention_cap(self.retention)
            ))
    }
}

/// `horizon` when it is at most the period of `retention`
/// ([`retention_cap`]). Pure.
///
/// Errors: [`KeyHorizonAboveRetention`] naming `task`.
pub fn check_key_horizon(
    task: &str,
    horizon: KeyHorizon,
    retention: EnqueueRetention,
) -> Result<KeyHorizon, KeyHorizonAboveRetention> {
    match horizon <= retention_cap(retention) {
        true => Ok(horizon),
        false => Err(KeyHorizonAboveRetention {
            task: task.to_owned(),
            horizon,
            retention,
        }),
    }
}

/// Validation failure building a [`KeyKeepWindow`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum KeyKeepWindowError {
    /// The keep window has a sub-microsecond component that PostgreSQL
    /// `interval` cannot preserve without truncation.
    #[error("key keep window {value:?} must be a whole number of microseconds")]
    NotWholeMicroseconds { value: Duration },
    /// The keep window overflows the signed 64-bit microsecond interval bound.
    #[error("key keep window microseconds overflow i64")]
    MicrosOverflow,
}

/// How long an idempotency key (`Once(key, keep)` or `Once.forever(key)`)
/// remains active after its subject run ends.
///
/// - [`KeyKeepWindow::For`] holds a finite duration in whole microseconds
///   (`0..=i64::MAX`, with no artificial upper cap). `0` is valid: the key
///   prevents duplicates while the run is open and expires immediately upon
///   run end.
/// - [`KeyKeepWindow::Forever`] keeps the key indefinitely (`keep IS NULL`,
///   closing with `expires_at = 'infinity'`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum KeyKeepWindow {
    /// Finite keep duration in whole microseconds (`0..=i64::MAX`).
    For(u64),
    /// Keep the key indefinitely (`keep IS NULL`, closing with `expires_at = 'infinity'`).
    Forever,
}

impl Default for KeyKeepWindow {
    fn default() -> Self {
        Self::ZERO
    }
}

impl KeyKeepWindow {
    /// Zero keep window: deduplicate only while the run is open.
    pub const ZERO: Self = Self::For(0);

    /// Forever keep window: key never expires after run end (`expires_at = 'infinity'`).
    pub const fn forever() -> Self {
        Self::Forever
    }

    /// Whether this keep window is [`KeyKeepWindow::Forever`].
    pub const fn is_forever(self) -> bool {
        matches!(self, Self::Forever)
    }

    /// Construct a finite keep window from whole microseconds (`0..=i64::MAX`).
    pub const fn from_micros(count: u64) -> Result<Self, KeyKeepWindowError> {
        match count <= i64::MAX as u64 {
            true => Ok(Self::For(count)),
            false => Err(KeyKeepWindowError::MicrosOverflow),
        }
    }

    /// Construct a finite keep window from whole seconds (`0` or positive, fitting `i64` micros).
    pub const fn from_seconds(count: u64) -> Result<Self, KeyKeepWindowError> {
        match count.checked_mul(MICROS_PER_SECOND) {
            Some(micros) => Self::from_micros(micros),
            None => Err(KeyKeepWindowError::MicrosOverflow),
        }
    }

    /// Construct a finite keep window from whole days (`0` or positive, fitting `i64` micros).
    pub const fn from_days(count: u64) -> Result<Self, KeyKeepWindowError> {
        match count.checked_mul(MICROS_PER_DAY) {
            Some(micros) => Self::from_micros(micros),
            None => Err(KeyKeepWindowError::MicrosOverflow),
        }
    }

    /// Construct a finite keep window from a [`Duration`] (whole microseconds, fitting `i64`).
    pub const fn from_duration(value: Duration) -> Result<Self, KeyKeepWindowError> {
        if !value.subsec_nanos().is_multiple_of(NANOS_PER_MICRO) {
            return Err(KeyKeepWindowError::NotWholeMicroseconds { value });
        }
        let micros = value.as_micros();
        match micros > i64::MAX as u128 {
            true => Err(KeyKeepWindowError::MicrosOverflow),
            false => Ok(Self::For(micros as u64)),
        }
    }

    /// Construct a keep window from [`crate::core::task::SendOnce`].
    pub const fn from_send_once(
        once: &crate::core::task::SendOnce,
    ) -> Result<Self, KeyKeepWindowError> {
        match once.keep_micros {
            None => Ok(Self::Forever),
            Some(micros) => match micros > i64::MAX as u64 {
                true => Err(KeyKeepWindowError::MicrosOverflow),
                false => Ok(Self::For(micros)),
            },
        }
    }

    /// Keep window in whole microseconds, or `None` for [`KeyKeepWindow::Forever`].
    pub const fn micros(self) -> Option<u64> {
        match self {
            Self::For(count) => Some(count),
            Self::Forever => None,
        }
    }

    /// Keep window in whole microseconds as `Option<i64>` for SQL interval binding
    /// (`None` binds `NULL`, storing `keep IS NULL`).
    pub const fn micros_as_i64(self) -> Option<i64> {
        match self {
            Self::For(count) => Some(count as i64),
            Self::Forever => None,
        }
    }

    /// Keep window as a [`Duration`], or `None` for [`KeyKeepWindow::Forever`].
    pub const fn as_duration(self) -> Option<Duration> {
        match self {
            Self::For(count) => Some(Duration::from_micros(count)),
            Self::Forever => None,
        }
    }
}

impl From<KeyHorizon> for KeyKeepWindow {
    fn from(horizon: KeyHorizon) -> Self {
        Self::For(horizon.micros())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::history::periods::RetentionDays;

    fn days(count: u64) -> KeyHorizon {
        KeyHorizon::from_days(count).expect("the test horizon is inside the bounds")
    }

    fn period(count: i64) -> EnqueueRetention {
        EnqueueRetention::Period(
            RetentionDays::parse_period(chrono::Duration::days(count))
                .expect("the test period is inside the bounds"),
        )
    }

    #[test]
    fn the_bounds_are_one_microsecond_and_thirty_days() {
        assert_eq!(KEY_HORIZON_MAX_DAYS, 30);
        assert_eq!(KEY_HORIZON_MAX_MICROS, 2_592_000_000_000);
        assert_eq!(KeyHorizon::from_micros(1).map(KeyHorizon::micros), Ok(1));
        assert_eq!(
            KeyHorizon::from_micros(KEY_HORIZON_MAX_MICROS).map(KeyHorizon::micros),
            Ok(KEY_HORIZON_MAX_MICROS)
        );
        assert_eq!(days(30).micros(), KEY_HORIZON_MAX_MICROS);
    }

    #[test]
    fn zero_is_refused() {
        for refused in [
            KeyHorizon::from_micros(0),
            KeyHorizon::from_seconds(0),
            KeyHorizon::from_minutes(0),
            KeyHorizon::from_hours(0),
            KeyHorizon::from_days(0),
            KeyHorizon::from_duration(Duration::ZERO),
        ] {
            assert_eq!(refused, Err(KeyHorizonInvalid::NotPositive));
        }
    }

    #[test]
    fn a_horizon_above_the_maximum_is_refused() {
        assert_eq!(
            KeyHorizon::from_micros(KEY_HORIZON_MAX_MICROS + 1),
            Err(KeyHorizonInvalid::AboveMaximum {
                value_micros: KEY_HORIZON_MAX_MICROS + 1
            })
        );
        assert_eq!(
            KeyHorizon::from_days(31),
            Err(KeyHorizonInvalid::AboveMaximum {
                value_micros: 31 * MICROS_PER_DAY
            })
        );
        assert_eq!(
            KeyHorizon::from_days(u64::MAX),
            Err(KeyHorizonInvalid::AboveMaximum {
                value_micros: u64::MAX
            })
        );
        assert_eq!(
            KeyHorizon::from_duration(Duration::MAX),
            Err(KeyHorizonInvalid::NotWholeMicroseconds {
                value: Duration::MAX
            })
        );
        assert_eq!(
            KeyHorizon::from_duration(Duration::from_secs(u64::MAX)),
            Err(KeyHorizonInvalid::AboveMaximum {
                value_micros: u64::MAX
            })
        );
    }

    #[test]
    fn each_constructor_counts_its_unit() {
        assert_eq!(
            KeyHorizon::from_seconds(2).map(KeyHorizon::micros),
            Ok(2_000_000)
        );
        assert_eq!(
            KeyHorizon::from_minutes(3).map(KeyHorizon::micros),
            Ok(180_000_000)
        );
        assert_eq!(
            KeyHorizon::from_hours(4).map(KeyHorizon::micros),
            Ok(14_400_000_000)
        );
        assert_eq!(days(5).micros(), 432_000_000_000);
        assert_eq!(
            KeyHorizon::from_duration(Duration::from_micros(1_500)).map(KeyHorizon::micros),
            Ok(1_500)
        );
    }

    #[test]
    fn a_duration_with_a_part_below_one_microsecond_is_refused() {
        let value = Duration::from_nanos(1_500);
        assert_eq!(
            KeyHorizon::from_duration(value),
            Err(KeyHorizonInvalid::NotWholeMicroseconds { value })
        );
    }

    #[test]
    fn the_json_form_is_the_microseconds_through_the_constructor() {
        assert_eq!(serde_json::to_string(&days(1)).unwrap(), "86400000000");
        assert_eq!(
            serde_json::from_str::<KeyHorizon>("86400000000").unwrap(),
            days(1)
        );
        assert!(serde_json::from_str::<KeyHorizon>("0").is_err());
        assert!(
            serde_json::from_str::<KeyHorizon>(&(KEY_HORIZON_MAX_MICROS + 1).to_string()).is_err()
        );
    }

    #[test]
    fn the_text_uses_the_largest_whole_unit() {
        assert_eq!(days(7).to_string(), "7 d");
        assert_eq!(KeyHorizon::from_hours(36).unwrap().to_string(), "36 h");
        assert_eq!(KeyHorizon::from_minutes(90).unwrap().to_string(), "90 min");
        assert_eq!(KeyHorizon::from_seconds(2).unwrap().to_string(), "2 s");
        assert_eq!(
            KeyHorizon::from_micros(1_500).unwrap().to_string(),
            "1500 µs"
        );
    }

    #[test]
    fn the_app_level_holds_when_no_other_level_declares() {
        let resolved = EffectiveKeyHorizon::resolve(days(1), None, None);
        assert_eq!(resolved.horizon(), days(1));
        assert_eq!(resolved.source(), KeyHorizonSource::App);
    }

    #[test]
    fn the_task_level_replaces_the_app_level() {
        let resolved = EffectiveKeyHorizon::resolve(days(1), Some(days(7)), None);
        assert_eq!(resolved.horizon(), days(7));
        assert_eq!(resolved.source(), KeyHorizonSource::Task);
    }

    #[test]
    fn the_key_level_replaces_the_task_and_app_levels() {
        let resolved = EffectiveKeyHorizon::resolve(days(1), Some(days(7)), Some(days(3)));
        assert_eq!(resolved.horizon(), days(3));
        assert_eq!(resolved.source(), KeyHorizonSource::Key);
        let without_task = EffectiveKeyHorizon::resolve(days(1), None, Some(days(3)));
        assert_eq!(without_task.source(), KeyHorizonSource::Key);
    }

    #[test]
    fn the_cap_is_the_period_clamped_to_key_horizon_max() {
        assert_eq!(retention_cap(EnqueueRetention::Default), days(7));
        assert_eq!(retention_cap(period(7)), days(7));
        assert_eq!(retention_cap(period(365)), days(30));
        assert_eq!(retention_cap(period(18_250)), days(30));
        assert_eq!(retention_cap(EnqueueRetention::Forever), days(30));
    }

    #[test]
    fn a_horizon_at_the_cap_passes_and_above_it_is_refused() {
        assert_eq!(
            check_key_horizon("receipt", days(7), period(7)),
            Ok(days(7))
        );
        let above = KeyHorizon::from_micros(7 * MICROS_PER_DAY + 1).unwrap();
        let refused = check_key_horizon("receipt", above, period(7)).unwrap_err();
        assert_eq!(
            refused,
            KeyHorizonAboveRetention {
                task: "receipt".to_owned(),
                horizon: above,
                retention: period(7),
            }
        );
        let error = refused.to_perennial_error(KeyHorizonSource::Task);
        assert_eq!(error.code, Some(EngineErrorCode::KeyHorizonAboveRetention));
        assert_eq!(error.notes, ["the horizon is declared at the task level"]);
        assert!(refused.to_string().contains("standard_7d (7 d)"));
        assert!(check_key_horizon("receipt", days(8), period(7)).is_err());
        assert!(check_key_horizon("receipt", days(7), EnqueueRetention::Default).is_ok());
    }

    #[test]
    fn a_record_kept_forever_caps_at_the_key_horizon_maximum() {
        assert_eq!(
            check_key_horizon("audit", days(30), EnqueueRetention::Forever),
            Ok(days(30))
        );
    }

    #[test]
    fn an_invalid_horizon_names_its_code() {
        let error =
            KeyHorizonInvalid::NotPositive.to_perennial_error("AppConfig.idempotency_key_horizon");
        assert_eq!(error.code, Some(EngineErrorCode::KeyHorizonInvalid));
        assert!(error
            .message
            .starts_with("AppConfig.idempotency_key_horizon: "));
    }

    #[test]
    fn key_keep_window_accepts_zero_extended_finite_and_forever() {
        assert_eq!(KeyKeepWindow::ZERO.micros(), Some(0));
        assert_eq!(KeyKeepWindow::ZERO.micros_as_i64(), Some(0));
        assert_eq!(KeyKeepWindow::ZERO.as_duration(), Some(Duration::ZERO));
        assert!(!KeyKeepWindow::ZERO.is_forever());
        assert_eq!(KeyKeepWindow::from_micros(0), Ok(KeyKeepWindow::ZERO));
        assert_eq!(KeyKeepWindow::from_seconds(0), Ok(KeyKeepWindow::ZERO));
        assert_eq!(KeyKeepWindow::from_days(0), Ok(KeyKeepWindow::ZERO));
        assert_eq!(
            KeyKeepWindow::from_duration(Duration::ZERO),
            Ok(KeyKeepWindow::ZERO)
        );

        let ninety_days = KeyKeepWindow::from_days(90).unwrap();
        assert_eq!(ninety_days.micros(), Some(90 * MICROS_PER_DAY));
        assert_eq!(
            ninety_days.micros_as_i64(),
            Some((90 * MICROS_PER_DAY) as i64)
        );
        assert_eq!(
            ninety_days.as_duration(),
            Some(Duration::from_secs(90 * 86_400))
        );

        let forever = KeyKeepWindow::forever();
        assert!(forever.is_forever());
        assert_eq!(forever.micros(), None);
        assert_eq!(forever.micros_as_i64(), None);
        assert_eq!(forever.as_duration(), None);

        let once_zero = crate::core::task::SendOnce::new("k-zero", 0).unwrap();
        assert_eq!(
            KeyKeepWindow::from_send_once(&once_zero),
            Ok(KeyKeepWindow::ZERO)
        );
        let once_90d = crate::core::task::SendOnce::new("k-90d", 90 * 86_400).unwrap();
        assert_eq!(KeyKeepWindow::from_send_once(&once_90d), Ok(ninety_days));
        let once_forever = crate::core::task::SendOnce::forever("k-forever").unwrap();
        assert_eq!(
            KeyKeepWindow::from_send_once(&once_forever),
            Ok(KeyKeepWindow::Forever)
        );

        assert_eq!(
            KeyKeepWindow::from_micros(i64::MAX as u64 + 1),
            Err(KeyKeepWindowError::MicrosOverflow)
        );
        assert_eq!(
            KeyKeepWindow::from_seconds(u64::MAX),
            Err(KeyKeepWindowError::MicrosOverflow)
        );
        assert!(matches!(
            KeyKeepWindow::from_duration(Duration::from_nanos(500)),
            Err(KeyKeepWindowError::NotWholeMicroseconds { .. })
        ));
        assert_eq!(
            KeyKeepWindow::from(days(7)).micros(),
            Some(days(7).micros())
        );
    }
}
