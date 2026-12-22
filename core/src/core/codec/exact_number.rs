//! The exact number that a JSON number text writes.
//!
//! A 64-bit integer and a double do not hold each number that a client can
//! write: an integer has up to [`MAX_INT_DIGITS`](super::MAX_INT_DIGITS)
//! digits, and two texts with more digits than a double holds read as one
//! double.

use super::strict_read::split_number_grammar;

/// The exact decimal number of a JSON number text. Texts that write one
/// number in different ways, as `1`, `1.0` and `10e-1`, give equal values.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ExactNumber<'text> {
    /// Zero, with any sign and any exponent.
    Zero,
    /// `digits` times ten to the power `power_of_ten`.
    Decimal {
        is_negative: bool,
        /// No zero at the start and none at the end.
        digits: String,
        power_of_ten: i64,
    },
    /// The power of ten is outside `i64`: the number is known by its text
    /// only, so two texts are equal when they are the same text.
    ByText(&'text str),
}

impl<'text> ExactNumber<'text> {
    /// The number that `literal` writes; `None` for a text that is no number
    /// of the JSON grammar. Pure.
    pub(crate) fn of(literal: &'text str) -> Option<Self> {
        let parts = split_number_grammar(literal)?;
        let fraction = parts.fraction.unwrap_or_default();
        let written = format!("{}{fraction}", parts.integer);
        let from_first = written.trim_start_matches('0');
        let digits = from_first.trim_end_matches('0');
        if digits.is_empty() {
            return Some(Self::Zero);
        }
        let zeros_at_end = from_first.len() - digits.len();
        let exponent = parts.exponent.unwrap_or("0");
        Some(match power_of_ten(exponent, fraction.len(), zeros_at_end) {
            Some(power_of_ten) => Self::Decimal {
                is_negative: parts.is_negative,
                digits: digits.to_owned(),
                power_of_ten,
            },
            None => Self::ByText(literal),
        })
    }
}

/// The power of ten of the last digit that is not zero, from the exponent of
/// the text; `None` when it is outside `i64`.
fn power_of_ten(exponent: &str, fraction_digits: usize, zeros_at_end: usize) -> Option<i64> {
    let written: i64 = exponent.parse().ok()?;
    written
        .checked_sub(i64::try_from(fraction_digits).ok()?)?
        .checked_add(i64::try_from(zeros_at_end).ok()?)
}

#[cfg(test)]
mod tests {
    use super::ExactNumber;

    fn number(literal: &str) -> ExactNumber<'_> {
        ExactNumber::of(literal).unwrap_or_else(|| panic!("{literal} is a JSON number"))
    }

    #[test]
    fn one_number_written_in_different_ways_is_equal() {
        for (one, other) in [
            ("1", "1.0"),
            ("1", "10e-1"),
            ("100", "1E+2"),
            ("-0.5", "-5e-1"),
            ("1e-05", "0.00001"),
            ("1e30", "1000000000000000000000000000000"),
            ("0", "-0.0"),
            ("0", "0e99999999999999999999"),
        ] {
            assert_eq!(number(one), number(other), "{one} and {other}");
        }
    }

    /// Each pair reads as one double; the first two are also outside the
    /// 64-bit integers.
    #[test]
    fn two_numbers_that_one_double_stands_for_are_not_equal() {
        for (one, other) in [
            (
                "340282366920938463463374607431768211455",
                "340282366920938463463374607431768211454",
            ),
            ("-9223372036854775809", "-9223372036854775810"),
            ("9007199254740993", "9007199254740992"),
            ("0.12345678901234567891", "0.12345678901234567892"),
            ("1e-400", "2e-400"),
        ] {
            assert_eq!(
                one.parse::<f64>().map(f64::to_bits),
                other.parse::<f64>().map(f64::to_bits),
                "{one} and {other} are one double"
            );
            assert_ne!(number(one), number(other), "{one} and {other}");
        }
        assert_ne!(number("1"), number("-1"));
        assert_ne!(number("1"), number("10"));
    }

    #[test]
    fn a_power_of_ten_outside_64_bits_is_compared_by_its_text() {
        let far = "1e-99999999999999999999";
        assert_eq!(number(far), ExactNumber::ByText(far));
        assert_eq!(number(far), number(far));
        assert_ne!(number(far), number("2e-99999999999999999999"));
    }

    #[test]
    fn a_text_that_is_no_json_number_has_no_number() {
        for literal in [
            "", "-", "true", "null", "01", "+1", ".5", "1.", "1e", "\"1\"",
        ] {
            assert_eq!(ExactNumber::of(literal), None, "{literal}");
        }
    }
}
