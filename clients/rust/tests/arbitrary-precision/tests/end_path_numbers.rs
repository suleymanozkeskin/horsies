//! A `serde_json::Value` serialized through the core's strict JSON writer
//! with `serde_json/arbitrary_precision` enabled in the build graph:
//! `serde_json` writes each number as a struct holding its source lexeme.
//! The strict JSON writer counts no nesting level for it and enforces every
//! number rule of a stored value.

use perennial_core::values::{JsonText, TextRule, MAX_VALUE_JSON_DEPTH};
use serde::Deserialize;
use serde_json::Value;

/// The most digits of an integer of a stored value.
const INTEGER_DIGITS_BOUND: usize = 4300;

fn stored(returned: &Value) -> Result<Vec<u8>, String> {
    JsonText::of(returned, TextRule::UserValue)
        .map(|text| text.get().as_bytes().to_vec())
        .map_err(|error| error.to_string())
}

/// The value of `text`, with no recursion limit (`unbounded_depth`): the
/// default limit of the reader is below `MAX_VALUE_JSON_DEPTH` levels.
fn parsed(text: &str) -> Value {
    let mut reader = serde_json::Deserializer::from_str(text);
    reader.disable_recursion_limit();
    Value::deserialize(&mut reader).expect("a JSON text")
}

fn arrays_around(levels: usize, number: &str) -> String {
    format!("{}{number}{}", "[".repeat(levels), "]".repeat(levels))
}

#[test]
fn a_user_value_of_the_most_levels_with_a_number_is_written_and_one_level_more_is_refused() {
    let at_bound = arrays_around(MAX_VALUE_JSON_DEPTH, "1");
    assert_eq!(stored(&parsed(&at_bound)), Ok(at_bound.into_bytes()));

    let message = stored(&parsed(&arrays_around(MAX_VALUE_JSON_DEPTH + 1, "1")))
        .expect_err("a level above the bound is refused");
    let expected = format!("nested deeper than {MAX_VALUE_JSON_DEPTH} levels");
    assert!(message.contains(&expected), "{message}");
}

#[test]
fn a_number_is_written_as_the_plain_path_writes_it() {
    let text = r#"{"a":[1,-2,3.5,123456789012345678901234567890]}"#;
    assert_eq!(stored(&parsed(text)), Ok(text.as_bytes().to_vec()));
}

/// The stored message of a refused number: the reason, and no digit of the
/// number.
#[test]
fn an_integer_of_more_than_4300_digits_is_refused() {
    let at_bound = "9".repeat(INTEGER_DIGITS_BOUND);
    assert_eq!(
        stored(&parsed(&at_bound)),
        Ok(at_bound.clone().into_bytes())
    );
    let digits = "9".repeat(INTEGER_DIGITS_BOUND + 1);
    let message = stored(&parsed(&format!("[{digits}]"))).expect_err("4301 digits are refused");
    assert!(
        message.contains("JSON integer has more than 4300 digits"),
        "{message}"
    );
    assert!(!message.contains("99999"), "the message names the number");
}

#[test]
fn a_float_outside_binary64_is_refused() {
    for text in ["1e400", "-1e400", "[1.5,1e400]"] {
        let message = stored(&parsed(text)).expect_err(text);
        assert!(
            message.contains("outside the finite binary64 range"),
            "{text}: {message}"
        );
    }
}

/// An integer token is written as an integer: `-0` is `0`, as in the other
/// clients.
#[test]
fn a_negative_zero_integer_is_written_as_zero() {
    assert_eq!(stored(&parsed("-0")), Ok(b"0".to_vec()));
    assert_eq!(stored(&parsed("[-0,0]")), Ok(b"[0,0]".to_vec()));
}

/// A float inside a `Value` is stored as the plain path stores the same
/// `f64`: the notation of Python's `json.dumps`, whatever text the number
/// carries under the flag.
#[test]
fn a_float_is_written_in_python_notation_as_the_plain_path_writes_it() {
    let table = [
        ("1e-05", "1e-05"),
        ("0.00001", "1e-05"),
        ("0.1", "0.1"),
        ("1.0", "1.0"),
        ("1E5", "100000.0"),
        ("[0.00001,0.1,1.0]", "[1e-05,0.1,1.0]"),
    ];
    for (text, expected) in table {
        assert_eq!(
            stored(&parsed(text)),
            Ok(expected.as_bytes().to_vec()),
            "{text}"
        );
    }
    let plain = JsonText::of(&vec![0.00001_f64, 0.1, 1.0], TextRule::UserValue)
        .expect("plain floats encode");
    assert_eq!(plain.get(), "[1e-05,0.1,1.0]");
}
