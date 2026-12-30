//! The bounds of the arguments of a call.

use crate::operations::wire::families::reads::arguments::{
    MaxWait, OutputStartWire, PageSize, StepAddress,
};
use crate::operations::wire::families::sends::requests::QueueOption;
use perennial_core_model::catalog::InvalidCallCode;
use perennial_core_model::core::defaults::STORED_VALUE_MAXIMUM;
use perennial_core_model::refusal::subject::RegisteredName;
use perennial_core_model::refusal::TextHasNul;
use perennial_core_model::wire::read::{ReadFailure, ReadWire, Reader, ValueArea, ValueRefused};
use perennial_core_model::wire::scalars::{BytesAboveBound, Text, TextRefused, UserJsonRefused};
use serde_json::{json, Value};
use std::time::Duration;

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

/// Each text argument of a call refuses a NUL character with one code: a text
/// with a bound, a registered name, a key and a queue name.
#[test]
fn a_text_with_a_nul_character_is_refused_by_the_reader_of_each_text() {
    let refused = Text::<4>::new("a\0b".to_owned()).expect_err("a NUL character");
    assert_eq!(refused, TextRefused::HasNul(TextHasNul { offset: 1 }));
    let given = json!("a\0b");
    for read in [
        read_refusal::<Text<4>>(&given),
        read_refusal::<RegisteredName>(&given),
        read_refusal::<perennial_core_model::refusal::KeyText>(&given),
        read_refusal::<QueueOption>(&given),
    ] {
        assert_eq!(read.code, InvalidCallCode::TextHasNul);
        assert!(read.detail.contains("at byte 1"), "{}", read.detail);
    }
}

#[test]
fn the_bounded_arguments_of_a_read_are_refused_at_their_constructors() {
    let wait = MaxWait::new(Duration::from_nanos(1_500)).expect_err("a part below a microsecond");
    assert_eq!(
        wait.invalid_call(),
        InvalidCallCode::DurationNotWholeMicroseconds
    );
    assert!(
        MaxWait::new(Duration::ZERO).is_ok(),
        "a wait of zero is a wait"
    );
    assert!(read_ok::<MaxWait>(&json!(0)), "0 microseconds reads once");
    let read = read_refusal::<MaxWait>(&json!(-1));
    assert_eq!(read.code, InvalidCallCode::DurationOutOfRange);
    let page = PageSize::new(0).expect_err("a page of 0 items");
    assert_eq!(page.invalid_call(), InvalidCallCode::CountOutOfRange);
    let after = OutputStartWire::after(1, -1).expect_err("a negative position");
    assert_eq!(after.invalid_call(), InvalidCallCode::CountOutOfRange);
    let node = StepAddress::node("n".repeat(256)).expect_err("a node id of 256 bytes");
    assert_eq!(node.invalid_call(), InvalidCallCode::TextSizeOutOfRange);
}

#[test]
fn a_payload_above_the_stored_bound_has_the_code_of_an_input_above_it() {
    use crate::operations::wire::families::sends::values::PayloadRefused;
    let above = UserJsonRefused::AboveBound(BytesAboveBound {
        bytes: STORED_VALUE_MAXIMUM + 1,
        maximum: STORED_VALUE_MAXIMUM,
    });
    assert_eq!(
        PayloadRefused(above).invalid_call(),
        InvalidCallCode::ValueTooLarge
    );
}
