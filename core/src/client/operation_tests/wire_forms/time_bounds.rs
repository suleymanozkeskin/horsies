//! The bounds of a length and an instant on the wire: a value above the wire
//! range is a refusal, and a part below one microsecond is never cut off.

use std::time::Duration;

use chrono::{TimeZone, Utc};
use serde_json::json;

use perennial_core_model::catalog::InvalidCallCode;
use perennial_core_model::wire::read::{ReadFailure, ReadWire, Reader, ValueArea};
use perennial_core_model::wire::scalars::{
    every_client_reads, instant_of_micros, micros_of_instant, InstantRefused, LengthRefused, Span,
};
use perennial_core_model::wire::shape::JSON_INTEGER_MAXIMUM;
use perennial_core_model::wire::write::{WireOut, WriteWire};

type Length = Span<{ JSON_INTEGER_MAXIMUM }>;

fn read<T: ReadWire>(value: &serde_json::Value) -> Result<T, ReadFailure> {
    T::read(&Reader::root(value, ValueArea::new(&[])))
}

fn refused_code<T>(read: Result<T, ReadFailure>) -> InvalidCallCode {
    match read {
        Err(ReadFailure::Value(value)) => value.code,
        Err(ReadFailure::Shape(shape)) => panic!("a value refusal was expected, got {shape:?}"),
        Ok(_) => panic!("a refusal was expected"),
    }
}

#[test]
fn a_length_above_the_wire_range_is_a_refusal_and_not_a_shape_failure() {
    let above = JSON_INTEGER_MAXIMUM + 1;
    assert_eq!(
        refused_code(read::<Length>(&json!(above))),
        InvalidCallCode::DurationOutOfRange
    );
    assert_eq!(
        refused_code(read::<Length>(&json!(i64::MAX))),
        InvalidCallCode::DurationOutOfRange
    );
}

#[test]
fn a_length_at_the_wire_maximum_is_read() {
    let read = read::<Length>(&json!(JSON_INTEGER_MAXIMUM)).expect("inside the bound");
    assert_eq!(read.0.as_micros(), JSON_INTEGER_MAXIMUM as u128);
}

#[test]
fn an_instant_outside_the_wire_range_is_a_refusal_and_not_a_shape_failure() {
    for micros in [JSON_INTEGER_MAXIMUM + 1, i64::MAX] {
        assert_eq!(
            refused_code(read::<chrono::DateTime<Utc>>(&json!(micros))),
            InvalidCallCode::DueTimeOverMaximum,
            "{micros}"
        );
    }
}

#[test]
fn an_instant_before_the_unix_epoch_is_refused_time_before_minimum() {
    for micros in [-1, -JSON_INTEGER_MAXIMUM - 1, i64::MIN] {
        assert_eq!(
            refused_code(read::<chrono::DateTime<Utc>>(&json!(micros))),
            InvalidCallCode::TimeBeforeMinimum,
            "{micros}"
        );
    }
    assert_eq!(
        read::<chrono::DateTime<Utc>>(&json!(0)).expect("the epoch is inside"),
        chrono::DateTime::<Utc>::UNIX_EPOCH
    );
    assert_eq!(
        micros_of_instant(chrono::DateTime::<Utc>::UNIX_EPOCH - chrono::Duration::seconds(1)),
        Err(InstantRefused::BeforeMinimum { micros: -1_000_000 })
    );
}

#[test]
fn an_instant_at_the_wire_edge_is_read() {
    let edge = read::<chrono::DateTime<Utc>>(&json!(JSON_INTEGER_MAXIMUM)).expect("inside");
    assert_eq!(edge.timestamp_micros(), JSON_INTEGER_MAXIMUM);
}

#[test]
fn a_length_with_a_part_below_one_microsecond_is_refused_by_the_checked_constructor() {
    assert_eq!(
        Length::new(Duration::from_nanos(1_500)),
        Err(LengthRefused::PartBelowMicrosecond)
    );
    assert!(Length::new(Duration::from_micros(2)).is_ok());
}

#[test]
fn a_length_above_its_bound_is_refused_by_the_checked_constructor() {
    let above = Duration::from_micros(JSON_INTEGER_MAXIMUM.unsigned_abs() + 1);
    assert!(matches!(
        Length::new(above),
        Err(LengthRefused::AboveBound { .. })
    ));
}

#[test]
fn a_length_above_i64_microseconds_does_not_write_as_a_length_inside_its_bound() {
    let huge = Span::<{ JSON_INTEGER_MAXIMUM }>(Duration::MAX);
    let written = huge.write(&mut WireOut::new());
    assert_eq!(written, json!(i64::MAX));
    assert_eq!(
        refused_code(read::<Length>(&written)),
        InvalidCallCode::DurationOutOfRange
    );
}

#[test]
fn an_instant_with_a_part_below_one_microsecond_is_refused_and_a_whole_one_is_kept() {
    let base = Utc
        .timestamp_opt(1_800_000_000, 0)
        .single()
        .expect("a time");
    assert_eq!(
        micros_of_instant(base + chrono::Duration::nanoseconds(500)),
        Err(InstantRefused::PartBelowMicrosecond)
    );
    assert_eq!(
        micros_of_instant(base + chrono::Duration::microseconds(7)),
        Ok(1_800_000_000_000_007)
    );
    assert!(matches!(
        instant_of_micros(i64::MAX),
        Err(InstantRefused::AboveMaximum { .. })
    ));
}

#[test]
fn every_client_reads_the_latest_time_of_the_wire_and_no_later_one() {
    let latest = Utc
        .timestamp_micros(JSON_INTEGER_MAXIMUM)
        .single()
        .expect("a time");
    assert!(every_client_reads(latest));
    assert!(!every_client_reads(
        latest + chrono::Duration::microseconds(1)
    ));
}

#[test]
fn an_instant_with_a_part_below_one_microsecond_answers_time_not_whole_microseconds() {
    let base = Utc
        .timestamp_opt(1_800_000_000, 0)
        .single()
        .expect("a time");
    let refused = micros_of_instant(base + chrono::Duration::nanoseconds(500))
        .expect_err("a part below one microsecond is refused");
    assert_eq!(
        refused.invalid_call(),
        InvalidCallCode::TimeNotWholeMicroseconds
    );
    assert_eq!(
        InvalidCallCode::TimeNotWholeMicroseconds.as_str(),
        "TIME_NOT_WHOLE_MICROSECONDS"
    );
    assert_eq!(
        InstantRefused::AboveMaximum { micros: i64::MAX }.invalid_call(),
        InvalidCallCode::DueTimeOverMaximum,
        "an instant above the wire maximum keeps its code"
    );
}

#[test]
fn a_length_with_a_part_below_one_microsecond_answers_duration_not_whole_microseconds() {
    let refused =
        Length::new(Duration::from_nanos(1_500)).expect_err("a part below one microsecond");
    assert_eq!(
        refused.invalid_call(),
        InvalidCallCode::DurationNotWholeMicroseconds
    );
    assert_eq!(
        InvalidCallCode::DurationNotWholeMicroseconds.as_str(),
        "DURATION_NOT_WHOLE_MICROSECONDS"
    );
    let above = Duration::from_micros(JSON_INTEGER_MAXIMUM.unsigned_abs() + 1);
    assert_eq!(
        Length::new(above)
            .expect_err("above the bound")
            .invalid_call(),
        InvalidCallCode::DurationOutOfRange,
        "a length above its bound keeps its code"
    );
}
