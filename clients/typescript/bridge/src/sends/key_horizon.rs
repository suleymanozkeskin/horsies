//! The key horizon of a task and of a keyed send, as the TypeScript package
//! passes it, and the core's rules on it.
//!
//! - [`DeclaredKeyHorizon`]: the horizon that a task declares, or none (its
//!   keyed sends take the app's).
//! - [`SendKeyArg`]: the key of one send and the horizon that the package
//!   resolved for it (the key's, else the task's, else the app's). It
//!   becomes the core's `SentKey` of the payload, so a resend claims with the
//!   same horizon.
//! - [`key_horizon_check`]: the cap of the horizon of a task (its own, else
//!   the app's) against the class that a send on its queue stamps when it
//!   names none (`check_key_horizon`, code `KEY_HORIZON_ABOVE_RETENTION`).
//!   `SendRules.keyHorizonCheck` calls it.
//! - [`key_horizon_lines`]: the text of `horsies check` for the horizon of
//!   the app and of each task, in the core's words (`KeyHorizon` and
//!   `KeyHorizonSource`).
//!
//! The package checks each horizon against its bounds first, so a count
//! outside 1 microsecond to 1825 days is a defect of the package: the
//! boundary refusal, `CLIENT_DEFECT`.

use horsies_core::{
    check_key_horizon, EffectiveKeyHorizon, HorsiesErrorCode, KeyHorizon, RetentionConfig, SentKey,
};
use napi_derive::napi;

use crate::call::guard::sync_call;
use crate::call::thrown::Envelope;
use crate::sends::refusals::{CoreRefusal, RefusalHelp};
use crate::values::boundary::BoundaryRefusal;

/// The horizon that a task declares for its keyed sends.
#[napi(
    discriminant = "kind",
    discriminant_case = "camelCase",
    object_to_js = false
)]
#[derive(Clone, Debug, PartialEq)]
pub enum DeclaredKeyHorizon {
    /// The task declares none: its keyed sends take the app's horizon.
    NotDeclared,
    /// Whole microseconds.
    Declared { micros: f64 },
}

impl DeclaredKeyHorizon {
    /// The declared horizon, `None` for none, or the refusal of a count
    /// outside the bounds. Pure.
    pub fn horizon(&self, subject: &str) -> Result<Option<KeyHorizon>, BoundaryRefusal> {
        match self {
            Self::NotDeclared => Ok(None),
            Self::Declared { micros } => key_horizon_of(subject, *micros).map(Some),
        }
    }
}

/// The key of one send: no key, or a key with the horizon that the package
/// resolved for the send, in whole microseconds.
#[napi(
    discriminant = "kind",
    discriminant_case = "camelCase",
    object_to_js = false
)]
#[derive(Clone, Debug, PartialEq)]
pub enum SendKeyArg {
    Unkeyed,
    Keyed { key: String, horizon_micros: f64 },
}

impl SendKeyArg {
    /// The core's key of the payload, `None` for an unkeyed send, or the
    /// refusal of a horizon outside the bounds. The core checks the key text
    /// itself (`CheckedSend::check`). Pure.
    pub fn sent_key(self) -> Result<Option<SentKey>, BoundaryRefusal> {
        match self {
            Self::Unkeyed => Ok(None),
            Self::Keyed {
                key,
                horizon_micros,
            } => key_horizon_of("idempotencyKey.horizonMicros", horizon_micros)
                .map(|horizon| Some(SentKey { key, horizon })),
        }
    }
}

/// The outcome of the cap check of the key horizon of one task.
#[napi(
    discriminant = "kind",
    discriminant_case = "camelCase",
    object_from_js = false
)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KeyHorizonCheck {
    Accepted,
    Refused { refusal: CoreRefusal },
}

/// The cap check of the task `task_name` on `queue`: its horizon (its own,
/// `declared`, else `app`) against the retention period of the class that a
/// send on `queue` stamps when it names none (the queue's mapping in
/// `retention`, else the 30-day default). A send that names a shorter class,
/// or a key with its own horizon, is checked at the send. Pure.
pub fn key_horizon_check(
    app: KeyHorizon,
    retention: &RetentionConfig,
    task_name: &str,
    queue: &str,
    declared: Option<KeyHorizon>,
) -> KeyHorizonCheck {
    let resolved = EffectiveKeyHorizon::resolve(app, declared, None);
    let class = retention.resolve_queue_retention(queue);
    match check_key_horizon(task_name, resolved.horizon(), class) {
        Ok(_horizon) => KeyHorizonCheck::Accepted,
        Err(refused) => {
            let error = refused.to_horsies_error(resolved.source());
            KeyHorizonCheck::Refused {
                refusal: CoreRefusal::coded(
                    HorsiesErrorCode::KeyHorizonAboveRetention,
                    error.message,
                    error.notes,
                    RefusalHelp::of(error.help_text),
                ),
            }
        }
    }
}

/// The text of the key horizons in `horsies check`: the app's horizon, and
/// the horizon of each task with the source that declares it.
#[napi(object, object_from_js = false)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeyHorizonLines {
    /// The app's horizon and its source: `1 d (app)`.
    pub app: String,
    /// One text per task, in the order of the list: `7 d (task)`, or the
    /// app's horizon with `(app)` for a task that declares none.
    pub tasks: Vec<String>,
}

/// The text of `horsies check` for the app's horizon of
/// `app_horizon_micros` and the declared horizon of each task of `tasks`,
/// in the order of the list. Each horizon reads as the core writes it: the
/// count in the largest whole unit (`d`, `h`, `min`, `s`, else `µs`), then
/// the source. A count outside the bounds throws `CLIENT_DEFECT`. Pure:
/// starts nothing.
#[napi(ts_return_type = "NativeEnvelope<KeyHorizonLines>")]
#[allow(
    clippy::needless_pass_by_value,
    reason = "napi-rs passes the arguments of a JavaScript call by value"
)]
pub fn key_horizon_lines(
    app_horizon_micros: f64,
    tasks: Vec<DeclaredKeyHorizon>,
) -> Envelope<KeyHorizonLines> {
    sync_call("key_horizon_lines", || {
        match lines_of(app_horizon_micros, &tasks) {
            Ok(lines) => Envelope::Value(lines),
            Err(refusal) => Envelope::Thrown(refusal.into()),
        }
    })
}

/// The lines of the app's horizon and of each task's. Pure.
fn lines_of(
    app_micros: f64,
    tasks: &[DeclaredKeyHorizon],
) -> Result<KeyHorizonLines, BoundaryRefusal> {
    let app = key_horizon_of("appHorizonMicros", app_micros)?;
    let tasks = tasks
        .iter()
        .map(|declared| {
            declared
                .horizon("tasks")
                .map(|horizon| source_text(EffectiveKeyHorizon::resolve(app, horizon, None)))
        })
        .collect::<Result<Vec<String>, BoundaryRefusal>>()?;
    Ok(KeyHorizonLines {
        app: source_text(EffectiveKeyHorizon::resolve(app, None, None)),
        tasks,
    })
}

/// A horizon and its source, as `horsies check` prints them in every client:
/// `7 d (task)`. Pure.
fn source_text(resolved: EffectiveKeyHorizon) -> String {
    format!("{} ({})", resolved.horizon(), resolved.source().as_str())
}

/// The largest whole number that a JavaScript number holds exactly: 2^53 - 1.
/// The longest key horizon in microseconds is below it.
const MAX_EXACT_NUMBER: f64 = 9_007_199_254_740_991.0;

/// The horizon of `micros` microseconds, or the refusal of `subject`: a
/// number that is not a whole count from 0 to 2^53 - 1, or a count outside
/// 1 microsecond to 1825 days. Pure.
fn key_horizon_of(subject: &str, micros: f64) -> Result<KeyHorizon, BoundaryRefusal> {
    let whole = micros.is_finite() && micros.fract() == 0.0;
    let count = match whole && (0.0..=MAX_EXACT_NUMBER).contains(&micros) {
        // The value is whole and in range, so the cast is exact.
        true => micros as u64,
        false => {
            return Err(BoundaryRefusal::new(
                subject,
                "a whole number of microseconds from 0 to 9007199254740991",
            ))
        }
    };
    KeyHorizon::from_micros(count)
        .map_err(|refused| BoundaryRefusal::new(subject, &refused.to_string()))
}

#[cfg(test)]
mod tests {
    use horsies_core::{EnqueueRetention, RetentionDays};

    use super::*;

    /// One day in microseconds, as the JavaScript number of the package.
    const MICROS_PER_DAY_NUMBER: f64 = 86_400_000_000.0;

    fn days(count: u64) -> KeyHorizon {
        KeyHorizon::from_days(count).expect("the test horizon is inside the bounds")
    }

    fn declared_days(count: f64) -> DeclaredKeyHorizon {
        DeclaredKeyHorizon::Declared {
            micros: count * MICROS_PER_DAY_NUMBER,
        }
    }

    /// The default retention config: every queue stamps the 30-day class.
    fn default_retention() -> RetentionConfig {
        RetentionConfig::default()
    }

    /// A retention config whose queue `long` stamps a 90-day class.
    fn long_queue_retention() -> RetentionConfig {
        let mut retention = RetentionConfig {
            retention_periods: vec![chrono::Duration::days(90)],
            ..RetentionConfig::default()
        };
        let _previous = retention
            .queue_retention
            .insert("long".to_owned(), Some(chrono::Duration::days(90)));
        retention
    }

    #[test]
    fn a_task_horizon_at_its_class_period_is_accepted() {
        assert_eq!(
            key_horizon_check(
                days(1),
                &default_retention(),
                "receipt",
                "default",
                Some(days(30))
            ),
            KeyHorizonCheck::Accepted,
        );
    }

    #[test]
    fn a_task_horizon_above_its_class_period_is_refused_with_its_source() {
        let checked = key_horizon_check(
            days(1),
            &default_retention(),
            "receipt",
            "default",
            Some(days(31)),
        );
        let KeyHorizonCheck::Refused { refusal } = checked else {
            panic!("a 31-day horizon on the 30-day class is refused: {checked:?}");
        };
        assert_eq!(refusal.code, "HRS-234");
        assert!(refusal.message.contains("receipt"), "{}", refusal.message);
        assert_eq!(
            refusal.notes,
            vec!["the horizon is declared at the task level".to_owned()]
        );
        assert!(matches!(refusal.help, RefusalHelp::Help { .. }));
    }

    #[test]
    fn the_app_horizon_is_checked_for_a_task_that_declares_none() {
        let checked = key_horizon_check(days(31), &default_retention(), "receipt", "default", None);
        let KeyHorizonCheck::Refused { refusal } = checked else {
            panic!("the app's 31 days on the 30-day class is refused: {checked:?}");
        };
        assert_eq!(
            refusal.notes,
            vec!["the horizon is declared at the app level".to_owned()]
        );
    }

    #[test]
    fn the_class_of_the_queue_mapping_is_the_cap() {
        let retention = long_queue_retention();
        assert_eq!(
            retention.resolve_queue_retention("long"),
            EnqueueRetention::Period(
                RetentionDays::parse_period(chrono::Duration::days(90)).expect("90 days")
            ),
        );
        assert_eq!(
            key_horizon_check(days(1), &retention, "receipt", "long", Some(days(90))),
            KeyHorizonCheck::Accepted,
        );
        assert!(matches!(
            key_horizon_check(days(1), &retention, "receipt", "long", Some(days(91))),
            KeyHorizonCheck::Refused { .. },
        ));
    }

    #[test]
    fn the_lines_name_each_horizon_in_the_largest_whole_unit_with_its_source() {
        let lines = lines_of(
            36.0 * 3_600_000_000.0,
            &[
                DeclaredKeyHorizon::NotDeclared,
                declared_days(7.0),
                DeclaredKeyHorizon::Declared { micros: 1_500.0 },
            ],
        )
        .expect("each horizon is inside the bounds");
        assert_eq!(
            lines,
            KeyHorizonLines {
                app: "36 h (app)".to_owned(),
                tasks: vec![
                    "36 h (app)".to_owned(),
                    "7 d (task)".to_owned(),
                    "1500 µs (task)".to_owned(),
                ],
            }
        );
    }

    #[test]
    fn a_count_outside_the_bounds_is_a_boundary_refusal() {
        assert_eq!(
            lines_of(0.0, &[]).map_err(|refusal| refusal.subject),
            Err("appHorizonMicros".to_owned()),
        );
        assert_eq!(
            lines_of(1.0, &[declared_days(1826.0)]).map_err(|refusal| refusal.subject),
            Err("tasks".to_owned()),
        );
    }

    #[test]
    fn a_fraction_or_a_negative_count_is_a_boundary_refusal() {
        for micros in [1.5, -1.0, f64::NAN, f64::INFINITY] {
            assert!(
                key_horizon_of("appHorizonMicros", micros).is_err(),
                "{micros}"
            );
        }
    }

    #[test]
    fn a_keyed_send_carries_its_horizon_into_the_payload_key() {
        let keyed = SendKeyArg::Keyed {
            key: "receipt:42".to_owned(),
            horizon_micros: 3.0 * MICROS_PER_DAY_NUMBER,
        };
        assert_eq!(
            keyed.sent_key(),
            Ok(Some(SentKey {
                key: "receipt:42".to_owned(),
                horizon: days(3),
            })),
        );
        assert_eq!(SendKeyArg::Unkeyed.sent_key(), Ok(None));
        assert_eq!(
            SendKeyArg::Keyed {
                key: "receipt:42".to_owned(),
                horizon_micros: 0.0,
            }
            .sent_key()
            .map_err(|refusal| refusal.subject),
            Err("idempotencyKey.horizonMicros".to_owned()),
        );
    }
}
