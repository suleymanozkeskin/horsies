//! The stored envelope of a success value ([`ok_envelope`]): the bytes and
//! the diagnoses of the build in one piece that it replaced, in a buffer of
//! its own length.

use std::sync::Arc;

use serde_json::value::RawValue;

use super::ok_envelope;
use crate::core::task::result::TaskResult;

/// The levels of the deepest value of [`values`]: more than the 128 levels
/// of a `serde_json` read with its recursion limit.
const DEEP_VALUE_LEVELS: usize = 200;

/// The characters of the largest value of [`values`]: `é` is 2 bytes in
/// UTF-8, so its text is 1 MiB.
const LARGE_VALUE_CHARS: usize = 512 * 1024;

/// The build in one piece that [`ok_envelope`] replaced: the envelope text
/// in a buffer that grows while it is written, then copied into a shared
/// string.
fn one_piece_envelope(value: &str) -> Result<Arc<str>, String> {
    let raw = serde_json::from_str::<&RawValue>(value).map_err(|error| error.to_string())?;
    serde_json::to_string(&TaskResult::Ok(raw))
        .map(Arc::from)
        .map_err(|error| error.to_string())
}

/// Value texts of every JSON kind: non-ASCII text, raw and escaped; nested
/// arrays and objects, one of [`DEEP_VALUE_LEVELS`] levels; white space
/// inside a value; an integer outside the 64-bit range; a value of 1 MiB.
fn values() -> Vec<String> {
    let fixed = [
        "null",
        "true",
        "false",
        "0",
        "-12.5e-3",
        "340282366920938463463374607431768211456",
        r#""plain""#,
        r#""Grüße, 日本語, 🐎""#,
        r#""ü🐎 \" \\ \/ \n \t""#,
        "[]",
        "{}",
        r#"[1,"two",[3,[4,[5]]],{"six":6}]"#,
        r#"{"a":[1,{"b":null,"c":"é"}],"d":{"e":{"f":[true,false,-0.0]}},"日本":"語"}"#,
        "{ \"spaced\" : [ 1 , 2 ] ,\n\t\"keys\" : { } }",
    ];
    let deep = format!(
        "{}\"ü\"{}",
        "[".repeat(DEEP_VALUE_LEVELS),
        "]".repeat(DEEP_VALUE_LEVELS),
    );
    let large = format!("\"{}\"", "é".repeat(LARGE_VALUE_CHARS));
    fixed
        .into_iter()
        .map(str::to_owned)
        .chain([deep, large])
        .collect()
}

#[test]
fn the_stored_envelope_has_the_bytes_of_the_build_in_one_piece() {
    for value in values() {
        let stored = ok_envelope(&value).expect("a JSON value builds its stored envelope");
        let one_piece =
            one_piece_envelope(&value).expect("a JSON value builds its envelope in one piece");
        assert_eq!(
            stored.as_str(),
            &*one_piece,
            "the stored envelope of the value {value:.80}",
        );
    }
}

#[test]
fn the_stored_envelope_fills_a_buffer_of_its_own_length() {
    for value in values() {
        let stored = ok_envelope(&value).expect("a JSON value builds its stored envelope");
        assert_eq!(
            stored.capacity(),
            stored.len(),
            "the buffer of the stored envelope of the value {value:.80}",
        );
    }
}

#[test]
fn a_text_that_is_not_json_gives_the_diagnosis_of_the_build_in_one_piece() {
    for value in ["", "not json", "{\"a\":", "[1,]", "1 2", "\"open"] {
        let refused = ok_envelope(value).expect_err("a text that is not JSON is refused");
        let refused_in_one_piece =
            one_piece_envelope(value).expect_err("the build in one piece refuses it too");
        assert_eq!(
            refused, refused_in_one_piece,
            "the diagnosis of the text {value:?}"
        );
    }
}
