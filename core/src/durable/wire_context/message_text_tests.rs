//! The message text of an error on the wire.

use crate::durable::wire_context::scalars::MessageText;
use perennial_core_model::catalog::InvalidCallCode;
use perennial_core_model::core::defaults::ERROR_MESSAGE_MAXIMUM;
use perennial_core_model::wire::read::{ReadFailure, ReadWire, Reader, ValueArea, ValueRefused};
use perennial_core_model::wire::scalars::RawBytes;
use serde_json::{json, Value};

/// The value refusal of the reader of `T` for `value`.
fn read_refusal<T: ReadWire + std::fmt::Debug>(value: &Value) -> ValueRefused {
    match T::read(&Reader::root(value, ValueArea::new(&[]))) {
        Err(ReadFailure::Value(refused)) => refused,
        other => panic!("the reader refuses the value: {other:?}"),
    }
}

/// The reader of `T` accepts `value`.
fn read_ok<T: ReadWire + std::fmt::Debug>(value: &Value) -> bool {
    T::read(&Reader::root(value, ValueArea::new(&[]))).is_ok()
}

/// The message of an error is no argument of a call: a body can raise a text
/// with a NUL character, and the end of the run stores a replacement.
#[test]
fn the_message_of_an_error_can_hold_a_nul_character() {
    assert!(read_ok::<MessageText>(&json!("out\0put")));
    let long = "m".repeat(ERROR_MESSAGE_MAXIMUM + 1);
    let read = read_refusal::<MessageText>(&json!(long));
    assert_eq!(read.code, InvalidCallCode::TextSizeOutOfRange);
}

#[test]
fn hand_built_bytes_above_their_bound_are_refused_with_byte_size_out_of_range() {
    let raw = RawBytes::<2>::new(vec![1, 2, 3]).expect_err("3 bytes are above 2");
    assert_eq!(raw.invalid_call(), InvalidCallCode::ByteSizeOutOfRange);
    let slot = crate::durable::wire_context::scalars::TextSlot::<3>::new("abcd".to_owned())
        .expect_err("4 bytes are above 3");
    assert_eq!(slot.invalid_call(), InvalidCallCode::ByteSizeOutOfRange);
}
