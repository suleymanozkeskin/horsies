//! A value outside the bound of its wire type is refused at its
//! constructor, with the code and the words that the reader of the wire
//! gives it: a call that a client builds by hand cannot skip a bound.

use std::time::Duration;

use serde_json::{json, Value};

use super::*;
use crate::operations::wire::families::reads::{MaxWait, OutputStartWire, PageSize, StepAddress};
use crate::operations::wire::read::{ValueArea, ValueRefused};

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

#[test]
fn a_hand_built_integer_outside_its_bound_is_refused_at_its_constructor_as_the_reader_refuses_it() {
    let refused = Int::<1, 100>::new(500).expect_err("500 is outside 1..=100");
    assert_eq!(
        refused,
        IntegerOutsideRange {
            given: 500,
            minimum: 1,
            maximum: 100
        }
    );
    let read = read_refusal::<Int<1, 100>>(&json!(500));
    assert_eq!(read.code, refused.invalid_call());
    assert_eq!(read.code, InvalidCallCode::CountOutOfRange);
    assert_eq!(read.detail, format!("args: {refused}"));
    assert_eq!(Int::<1, 100>::new(1).map(Int::get), Ok(1));
    assert_eq!(Int::<1, 100>::new(100).map(Int::get), Ok(100));
}

#[test]
fn a_hand_built_text_above_its_bound_is_refused_at_its_constructor_as_the_reader_refuses_it() {
    let refused = Text::<4>::new("hello".to_owned()).expect_err("5 bytes are above 4");
    assert_eq!(
        refused,
        TextAboveBound {
            bytes: 5,
            maximum: 4
        }
    );
    let read = read_refusal::<Text<4>>(&json!("hello"));
    assert_eq!(read.code, InvalidCallCode::TextSizeOutOfRange);
    assert_eq!(read.code, refused.invalid_call());
    assert_eq!(read.detail, format!("args: {refused}"));
    assert_eq!(
        Text::<4>::new("four".to_owned()).map(|text| text.0),
        Ok("four".to_owned())
    );
}

#[test]
fn a_hand_built_length_above_its_bound_is_refused_at_its_constructor_as_the_reader_refuses_it() {
    let refused =
        Span::<1_000>::new(Duration::from_micros(1_001)).expect_err("1,001 µs are above 1,000");
    let read = read_refusal::<Span<1_000>>(&json!(1_001));
    assert_eq!(read.code, InvalidCallCode::DurationOutOfRange);
    assert_eq!(read.code, refused.invalid_call());
    assert_eq!(read.detail, format!("args: {refused}"));
}

#[test]
fn a_hand_built_list_above_its_bound_is_refused_at_its_constructor_as_the_reader_refuses_it() {
    let refused =
        Items::<Int<0, 9>, 2>::new(vec![Int(1), Int(2), Int(3)]).expect_err("3 items are above 2");
    let read = read_refusal::<Items<Int<0, 9>, 2>>(&json!([1, 2, 3]));
    assert_eq!(read.code, InvalidCallCode::CountOutOfRange);
    assert_eq!(read.code, refused.invalid_call());
    assert_eq!(read.detail, format!("args: {refused}"));
}

#[test]
fn a_hand_built_smallint_or_decimal_outside_its_bound_is_refused_with_count_out_of_range() {
    let small = SmallInt::<1, 100>::new(0).expect_err("0 is outside 1..=100");
    let read = read_refusal::<SmallInt<1, 100>>(&json!(0));
    assert_eq!(read.code, small.invalid_call());
    assert_eq!(read.detail, format!("args: {small}"));
    let decimal = Decimal::<0, 10>::new(11).expect_err("11 is outside 0..=10");
    assert_eq!(decimal.invalid_call(), InvalidCallCode::CountOutOfRange);
}

#[test]
fn hand_built_bytes_above_their_bound_are_refused_with_byte_size_out_of_range() {
    let raw = RawBytes::<2>::new(vec![1, 2, 3]).expect_err("3 bytes are above 2");
    assert_eq!(raw.invalid_call(), InvalidCallCode::ByteSizeOutOfRange);
    let slot = crate::operations::wire::context::scalars::TextSlot::<3>::new("abcd".to_owned())
        .expect_err("4 bytes are above 3");
    assert_eq!(slot.invalid_call(), InvalidCallCode::ByteSizeOutOfRange);
}

#[test]
fn a_hand_built_user_value_that_is_not_json_is_refused_with_input_not_json() {
    let refused = UserJson::new("not json".to_owned()).expect_err("not JSON");
    assert!(matches!(refused, UserJsonRefused::NotJson(_)));
    assert_eq!(refused.invalid_call(), InvalidCallCode::InputNotJson);
    assert_eq!(
        UserJson::new(r#"{"n":1}"#.to_owned()).map(UserJson::into_bytes),
        Ok(br#"{"n":1}"#.to_vec())
    );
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
fn a_json_text_that_is_no_user_value_is_refused_with_input_refused() {
    let refused = UserJson::new(r#"{"__horsies_kind":1}"#.to_owned()).expect_err("a reserved key");
    assert!(matches!(refused, UserJsonRefused::NotUserValue(_)));
    assert_eq!(refused.invalid_call(), InvalidCallCode::InputRefused);
}

#[test]
fn a_user_value_above_the_stored_bound_is_refused_with_value_too_large() {
    let refused = UserJsonRefused::AboveBound(BytesAboveBound {
        bytes: STORED_VALUE_MAXIMUM + 1,
        maximum: STORED_VALUE_MAXIMUM,
    });
    assert_eq!(refused.invalid_call(), InvalidCallCode::ValueTooLarge);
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

#[test]
fn a_slot_of_a_user_value_above_its_bound_is_a_value_that_is_too_large() {
    let slot = json!({"offset": 0, "length": 5});
    let reader = Reader::root(&slot, ValueArea::new(b"12345"));
    let code_above = |read: Result<&[u8], ReadFailure>| match read {
        Err(ReadFailure::Value(refused)) => refused.code,
        other => panic!("five bytes are above a bound of four: {other:?}"),
    };
    assert_eq!(
        code_above(reader.value_slot(4)),
        InvalidCallCode::ValueTooLarge
    );
    assert_eq!(
        code_above(reader.slot(4)),
        InvalidCallCode::ByteSizeOutOfRange
    );
    assert_eq!(reader.value_slot(5).expect("five bytes fit"), b"12345");
}
