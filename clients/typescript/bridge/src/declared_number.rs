//! A number of a declaration as the TypeScript client writes it, read wide.
//!
//! The bridge refuses no number for its value: a number that is not whole, or
//! whole and outside the signed 64-bit range, reaches the core's check as a
//! [`DeclaredNumber`], and the check refuses each number outside the bound of
//! its field (`VALUE_OUT_OF_BOUND`). Only a value that is no number at all is a
//! defect of the package (a serde error of the bundle).
//!
//! The wire form: a JSON number, or the text that JavaScript writes for a
//! number that JSON has no form for (`"NaN"`, `"Infinity"`, `"-Infinity"`:
//! `JSON.stringify` would write `null` for each, so the client writes their
//! text).

use std::fmt;

use perennial_core::check::{DeclaredNumber, DeclaredSign};
use perennial_core::host::WorkflowVersionNumber;
use serde::de::{self, Visitor};
use serde::{Deserialize, Deserializer};

/// The texts of JavaScript's `String(value)` for a number that is not finite.
const NOT_FINITE_TEXTS: [&str; 3] = ["NaN", "Infinity", "-Infinity"];

/// The first `f64` above the signed 64-bit range: 2^63. Every `f64` below it
/// and at or above -2^63 converts to an `i64` exactly when it is whole.
const FLOAT_ABOVE_64_BITS: f64 = 9_223_372_036_854_775_808.0;

/// The smallest magnitude that JavaScript writes without an exponent (1e-6),
/// and the first one that it writes with an exponent again (1e21): the bounds
/// of `Number.prototype.toString` (ECMA-262, Number::toString).
const JAVASCRIPT_FIXED_NOTATION: std::ops::Range<f64> = 1e-6..1e21;

/// A number of a declaration, read wide from the bundle.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WideNumber(pub DeclaredNumber);

impl WideNumber {
    /// The number for the check. Pure.
    pub fn declared(self) -> DeclaredNumber {
        self.0
    }
}

impl<'de> Deserialize<'de> for WideNumber {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer
            .deserialize_any(WideNumberVisitor)
            .map(WideNumber)
    }
}

struct WideNumberVisitor;

impl Visitor<'_> for WideNumberVisitor {
    type Value = DeclaredNumber;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a number, or the text NaN, Infinity or -Infinity")
    }

    fn visit_i64<E: de::Error>(self, value: i64) -> Result<DeclaredNumber, E> {
        Ok(DeclaredNumber::Whole(value))
    }

    fn visit_u64<E: de::Error>(self, value: u64) -> Result<DeclaredNumber, E> {
        Ok(match i64::try_from(value) {
            Ok(whole) => DeclaredNumber::Whole(whole),
            Err(_) => DeclaredNumber::WholeOutside64Bits {
                sign: DeclaredSign::Positive,
                text: value.to_string(),
            },
        })
    }

    fn visit_f64<E: de::Error>(self, value: f64) -> Result<DeclaredNumber, E> {
        Ok(of_float(value))
    }

    fn visit_str<E: de::Error>(self, text: &str) -> Result<DeclaredNumber, E> {
        match NOT_FINITE_TEXTS.contains(&text) {
            true => Ok(DeclaredNumber::NotWhole {
                text: text.to_owned(),
            }),
            false => Err(E::invalid_value(de::Unexpected::Str(text), &self)),
        }
    }
}

/// The declared number of a JavaScript number that JSON carried as a float:
/// whole inside the signed 64-bit range, whole outside it, or not whole. Its
/// text is the text that JavaScript writes for it. Pure.
fn of_float(value: f64) -> DeclaredNumber {
    let whole = value.is_finite() && value.fract() == 0.0;
    let inside = (-FLOAT_ABOVE_64_BITS..FLOAT_ABOVE_64_BITS).contains(&value);
    match (whole, inside) {
        // A whole float inside the signed 64-bit range converts exactly.
        (true, true) => DeclaredNumber::Whole(value as i64),
        (true, false) => DeclaredNumber::WholeOutside64Bits {
            sign: match value.is_sign_negative() {
                true => DeclaredSign::Negative,
                false => DeclaredSign::Positive,
            },
            text: javascript_text(value),
        },
        (false, _) => DeclaredNumber::NotWhole {
            text: javascript_text(value),
        },
    }
}

/// The text that JavaScript's `String(value)` writes for `value`: the
/// shortest digits that read back as the same number, in fixed notation from
/// 1e-6 to below 1e21 and with an exponent (`1e+21`, `1.5e-7`) outside. Pure.
fn javascript_text(value: f64) -> String {
    if !value.is_finite() {
        return match (value.is_nan(), value.is_sign_positive()) {
            (true, _) => "NaN".to_owned(),
            (false, true) => "Infinity".to_owned(),
            (false, false) => "-Infinity".to_owned(),
        };
    }
    let magnitude = value.abs();
    if magnitude == 0.0 || JAVASCRIPT_FIXED_NOTATION.contains(&magnitude) {
        return format!("{value}");
    }
    let exponent_form = format!("{value:e}");
    match exponent_form.split_once('e') {
        Some((digits, exponent)) if !exponent.starts_with('-') => {
            format!("{digits}e+{exponent}")
        }
        Some(_) | None => exponent_form,
    }
}

/// The version of a body, a builder or a value type when the code key holds
/// it (1 to 32,767, the bound of [`WorkflowVersionNumber`]); none otherwise.
///
/// The bridge registers no code under a version outside the key: the check
/// refuses the declaration of that version (`VALUE_OUT_OF_BOUND`, from the
/// same number), and with no code under it the check reports no second
/// problem for it (no `IMPLEMENTATION_NOT_LISTED`, no `DEFINITION_NOT_LISTED`).
/// Pure.
pub fn code_key_version(version: &DeclaredNumber) -> Option<WorkflowVersionNumber> {
    let whole = version.whole()?;
    let narrow = i16::try_from(whole).ok()?;
    WorkflowVersionNumber::new(narrow).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(json: &str) -> DeclaredNumber {
        serde_json::from_str::<WideNumber>(json)
            .expect("a number reads")
            .declared()
    }

    fn not_whole(text: &str) -> DeclaredNumber {
        DeclaredNumber::NotWhole {
            text: text.to_owned(),
        }
    }

    fn outside(text: &str) -> DeclaredNumber {
        let sign = match text.starts_with('-') {
            true => DeclaredSign::Negative,
            false => DeclaredSign::Positive,
        };
        DeclaredNumber::WholeOutside64Bits {
            sign,
            text: text.to_owned(),
        }
    }

    #[test]
    fn a_whole_number_of_the_64_bit_range_is_whole() {
        assert_eq!(read("7"), DeclaredNumber::Whole(7));
        assert_eq!(read("-1"), DeclaredNumber::Whole(-1));
        assert_eq!(read("9223372036854775807"), DeclaredNumber::Whole(i64::MAX));
        assert_eq!(
            read("-9223372036854775808"),
            DeclaredNumber::Whole(i64::MIN)
        );
        assert_eq!(read("5e0"), DeclaredNumber::Whole(5));
    }

    #[test]
    fn a_whole_number_outside_the_64_bit_range_keeps_the_text_of_javascript() {
        // `String(2 ** 63)` and `String(2 ** 64)` in JavaScript.
        assert_eq!(read("9223372036854776000"), outside("9223372036854776000"));
        assert_eq!(
            read("18446744073709552000"),
            outside("18446744073709552000")
        );
        assert_eq!(
            read("-18446744073709552000"),
            outside("-18446744073709552000")
        );
        assert_eq!(read("1e+21"), outside("1e+21"));
    }

    #[test]
    fn a_number_with_a_fraction_keeps_the_text_of_javascript() {
        assert_eq!(read("1.5"), not_whole("1.5"));
        assert_eq!(read("-0.25"), not_whole("-0.25"));
        assert_eq!(read("1.5e-7"), not_whole("1.5e-7"));
        assert_eq!(read("0.000001"), not_whole("0.000001"));
    }

    #[test]
    fn the_text_of_a_number_that_is_not_finite_is_not_whole() {
        assert_eq!(read("\"NaN\""), not_whole("NaN"));
        assert_eq!(read("\"Infinity\""), not_whole("Infinity"));
        assert_eq!(read("\"-Infinity\""), not_whole("-Infinity"));
    }

    #[test]
    fn a_value_that_is_no_number_is_refused() {
        for json in ["null", "\"7\"", "\"nan\"", "true", "[]"] {
            assert!(
                serde_json::from_str::<WideNumber>(json).is_err(),
                "{json} is no number"
            );
        }
    }

    #[test]
    fn a_number_inside_a_tagged_enum_reads_wide() {
        #[derive(Deserialize)]
        #[serde(tag = "kind")]
        enum Tagged {
            #[serde(rename = "N")]
            N { value: WideNumber },
        }
        let Tagged::N { value } =
            serde_json::from_str::<Tagged>(r#"{"kind":"N","value":18446744073709552000}"#)
                .expect("a tagged number reads");
        assert_eq!(value.declared(), outside("18446744073709552000"));
    }

    #[test]
    fn a_code_key_version_is_one_to_32767() {
        let key =
            |number: DeclaredNumber| code_key_version(&number).map(WorkflowVersionNumber::get);
        assert_eq!(key(DeclaredNumber::Whole(1)), Some(1));
        assert_eq!(key(DeclaredNumber::Whole(32_767)), Some(32_767));
        assert_eq!(key(DeclaredNumber::Whole(0)), None);
        assert_eq!(key(DeclaredNumber::Whole(32_768)), None);
        assert_eq!(key(not_whole("1.5")), None);
        assert_eq!(key(outside("18446744073709552000")), None);
    }
}
