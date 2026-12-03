//! A `serde_json::Value` returned by a task body, with `arbitrary_precision`
//! on in the build graph: serde_json writes each number as a struct that holds
//! its text. The end path counts no level for it and refuses its text by the
//! rules of a number of a stored value.

use std::convert::Infallible;

use horsies::__private::serde::Deserialize;
use horsies::__private::{blocking_end_path, EncodePlainOutput, OutputProbe, RawTaskResult};
use horsies::TaskError;
use serde_json::Value;

/// The most levels of arrays and objects of a stored value.
const DEPTH_BOUND: usize = 200;

/// The most digits of an integer of a stored value.
const INTEGER_DIGITS_BOUND: usize = 4300;

/// What the end path of a blocking body stores for `returned`, selected the
/// way the task macros select it. `Err` holds the message of the error.
// The call has the form of the task macros, `(&OutputProbe::new(value))`,
// so the encode is the one that the macros select.
#[allow(clippy::needless_borrow)]
fn stored(returned: Value) -> Result<Vec<u8>, String> {
    let result = blocking_end_path(
        Ok::<Value, TaskError<Infallible>>(returned),
        |value, path| (&OutputProbe::new(value)).encode_end(path),
    );
    match result {
        RawTaskResult::Ok(blocks) => Ok(blocks.into_vec()),
        RawTaskResult::OverBound(over) => Err(over.to_string()),
        RawTaskResult::Err(error) => Err(error.message.unwrap_or_default()),
    }
}

/// The value of `text`, with no recursion limit (the build has
/// `unbounded_depth`): the default limit of the reader is below 200 levels.
fn parsed(text: &str) -> Value {
    let mut reader = serde_json::Deserializer::from_str(text);
    reader.disable_recursion_limit();
    Value::deserialize(&mut reader).expect("a JSON text")
}

fn arrays_around(levels: usize, number: &str) -> String {
    format!("{}{number}{}", "[".repeat(levels), "]".repeat(levels))
}

#[test]
fn a_value_of_200_levels_with_a_number_is_written_and_201_is_refused() {
    let at_bound = arrays_around(DEPTH_BOUND, "1");
    assert_eq!(stored(parsed(&at_bound)), Ok(at_bound.into_bytes()));

    let message =
        stored(parsed(&arrays_around(DEPTH_BOUND + 1, "1"))).expect_err("201 levels are refused");
    assert!(message.contains("nested deeper than 200"), "{message}");
}

#[test]
fn a_number_is_written_as_the_plain_path_writes_it() {
    let text = r#"{"a":[1,-2,3.5,123456789012345678901234567890]}"#;
    assert_eq!(stored(parsed(text)), Ok(text.as_bytes().to_vec()));
}

/// The stored message of a refused number: the reason, and no digit of the
/// number.
#[test]
fn an_integer_of_more_than_4300_digits_is_refused() {
    let at_bound = "9".repeat(INTEGER_DIGITS_BOUND);
    assert_eq!(stored(parsed(&at_bound)), Ok(at_bound.clone().into_bytes()));
    let digits = "9".repeat(INTEGER_DIGITS_BOUND + 1);
    let message = stored(parsed(&format!("[{digits}]"))).expect_err("4301 digits are refused");
    assert!(
        message.contains("a number is refused: JSON integer has more than 4300 digits"),
        "{message}"
    );
    assert!(!message.contains("99999"), "the message names the number");
}

#[test]
fn a_float_outside_binary64_is_refused() {
    for text in ["1e400", "-1e400", "[1.5,1e400]"] {
        let message = stored(parsed(text)).expect_err(text);
        assert!(
            message
                .contains("a number is refused: JSON number is outside the finite binary64 range"),
            "{text}: {message}"
        );
    }
}

/// An integer token is written as an integer: `-0` is `0`, as in the other
/// clients.
#[test]
fn a_negative_zero_integer_is_written_as_zero() {
    assert_eq!(stored(parsed("-0")), Ok(b"0".to_vec()));
    assert_eq!(stored(parsed("[-0,0]")), Ok(b"[0,0]".to_vec()));
}

/// A float inside a `Value` is stored as the plain path stores the same
/// `f64`: the notation of Python's `json.dumps`, whatever text the number
/// carries under the flag.
#[test]
// The call has the form of the task macros, `(&OutputProbe::new(value))`,
// so the encode is the one that the macros select.
#[allow(clippy::needless_borrow)]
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
            stored(parsed(text)),
            Ok(expected.as_bytes().to_vec()),
            "{text}"
        );
    }
    let plain = blocking_end_path(
        Ok::<Vec<f64>, TaskError<Infallible>>(vec![0.00001, 0.1, 1.0]),
        |value, path| (&OutputProbe::new(value)).encode_end(path),
    );
    match plain {
        RawTaskResult::Ok(blocks) => assert_eq!(blocks.into_vec(), b"[1e-05,0.1,1.0]".to_vec()),
        RawTaskResult::OverBound(over) => panic!("the plain path went over the bound: {over}"),
        RawTaskResult::Err(error) => panic!("the plain path refused: {error:?}"),
    }
}
