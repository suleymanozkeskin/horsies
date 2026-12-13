//! The reader of the members of a command record, and the scalar forms that
//! the writers use: a text, an integer, a hyphenated UUID, a decimal text of
//! microseconds, lower-case hex and an optional value.
//!
//! Each form reads exactly what its writer writes. A form refuses another
//! spelling of the same value (an upper-case UUID, a decimal text with a
//! leading zero, upper-case hex, a float for an integer), because no writer
//! writes it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::str::FromStr;
use std::time::Duration;

use serde_json::{Map, Value};
use uuid::Uuid;

use super::{LostCommandRefused, MemberPath, RecordObject, UnknownName};
use crate::core::codec::{from_json_bytes, JsonReadError};

/// Microseconds in one second.
const MICROSECONDS_PER_SECOND: u128 = 1_000_000;

/// Nanoseconds in one microsecond.
const NANOSECONDS_PER_MICROSECOND: u32 = 1_000;

/// The value of the hex digit `a`.
const HEX_LETTER_BASE: u8 = 10;

/// The bits of the high hex digit of a byte.
const HEX_DIGIT_BITS: u32 = 4;

/// A member value is not of the form that its writer writes. The reader of
/// the member turns it into `MemberMalformed` with the path of the member.
pub(super) struct NotOfForm;

/// The members of one object of a record that are not read yet.
pub(super) struct RecordMembers {
    object: RecordObject,
    members: Map<String, Value>,
}

impl RecordMembers {
    /// The members of the top object of the record in `payload`, read by the
    /// strict JSON reader of the core (its depth bound included).
    ///
    /// Errors: `NotStrictJson`, `JsonValueNotReadable`, `NotAnObject`.
    pub(super) fn of_payload(payload: &[u8]) -> Result<Self, LostCommandRefused> {
        let value: Value = from_json_bytes(payload).map_err(|error| match error {
            JsonReadError::Refused(cause) => LostCommandRefused::NotStrictJson { cause },
            JsonReadError::Decode(_) => LostCommandRefused::JsonValueNotReadable,
        })?;
        let Value::Object(members) = value else {
            return Err(LostCommandRefused::NotAnObject);
        };
        Ok(Self {
            object: RecordObject::Record,
            members,
        })
    }

    /// The members of the object under `member`, taken from this object.
    ///
    /// Errors: `MemberMissing`; `MemberMalformed` when the value is no
    /// object.
    pub(super) fn object(&mut self, member: &'static str) -> Result<Self, LostCommandRefused> {
        let members = self.read(member, |value| match value {
            Value::Object(members) => Ok(members),
            Value::Null
            | Value::Bool(_)
            | Value::Number(_)
            | Value::String(_)
            | Value::Array(_) => Err(NotOfForm),
        })?;
        Ok(Self {
            object: RecordObject::Member(member),
            members,
        })
    }

    /// The path of `member` in this object. Pure.
    pub(super) fn path(&self, member: &'static str) -> MemberPath {
        MemberPath {
            object: self.object,
            member,
        }
    }

    /// Whether this object holds `member`. Pure.
    pub(super) fn contains(&self, member: &'static str) -> bool {
        self.members.contains_key(member)
    }

    /// Whether every member of this object is taken. Pure.
    pub(super) fn is_empty(&self) -> bool {
        self.members.is_empty()
    }

    /// Takes the value of `member`; none when the object has no such member.
    pub(super) fn take(&mut self, member: &'static str) -> Option<Value> {
        self.members.remove(member)
    }

    /// Takes `member` and reads it by `form`.
    ///
    /// Errors: `MemberMissing` when the object has no such member;
    /// `MemberMalformed` when `form` refuses its value.
    pub(super) fn read<T>(
        &mut self,
        member: &'static str,
        form: impl FnOnce(Value) -> Result<T, NotOfForm>,
    ) -> Result<T, LostCommandRefused> {
        let path = self.path(member);
        match self.take(member) {
            Some(value) => {
                form(value).map_err(|NotOfForm| LostCommandRefused::MemberMalformed { path })
            }
            None => Err(LostCommandRefused::MemberMissing { path }),
        }
    }

    /// Ends the read of this object.
    ///
    /// Errors: `MemberUnknown` with the first member that is not taken.
    pub(super) fn finish(self) -> Result<(), LostCommandRefused> {
        match self.members.keys().next() {
            Some(name) => Err(LostCommandRefused::MemberUnknown {
                object: self.object,
                name: UnknownName::of(name),
            }),
            None => Ok(()),
        }
    }
}

/// A JSON text.
pub(super) fn text_of(value: Value) -> Result<String, NotOfForm> {
    match value {
        Value::String(text) => Ok(text),
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::Array(_) | Value::Object(_) => {
            Err(NotOfForm)
        }
    }
}

/// A JSON integer that `T` holds. A float (`3.0`) is refused.
pub(super) fn integer_of<T: TryFrom<i64>>(value: &Value) -> Result<T, NotOfForm> {
    let wide = value.as_i64().ok_or(NotOfForm)?;
    T::try_from(wide).map_err(|_| NotOfForm)
}

/// A UUID as its hyphenated lower-case text, the form that `serde` writes.
pub(super) fn uuid_of(value: &Value) -> Result<Uuid, NotOfForm> {
    let text = value.as_str().ok_or(NotOfForm)?;
    let id = Uuid::try_parse(text).map_err(|_| NotOfForm)?;
    match id.hyphenated().to_string() == text {
        true => Ok(id),
        false => Err(NotOfForm),
    }
}

/// A number written as its canonical decimal text (`to_string`): no sign
/// for a positive number, no leading zero.
pub(super) fn decimal_text_of<T: FromStr + ToString>(value: &Value) -> Result<T, NotOfForm> {
    let text = value.as_str().ok_or(NotOfForm)?;
    let number = text.parse::<T>().map_err(|_| NotOfForm)?;
    match number.to_string() == text {
        true => Ok(number),
        false => Err(NotOfForm),
    }
}

/// The duration of `micros` microseconds.
///
/// Errors: [`NotOfForm`] when the seconds pass `u64`.
pub(super) fn duration_of_micros(micros: u128) -> Result<Duration, NotOfForm> {
    let seconds = u64::try_from(micros / MICROSECONDS_PER_SECOND).map_err(|_| NotOfForm)?;
    let rest = u32::try_from(micros % MICROSECONDS_PER_SECOND).map_err(|_| NotOfForm)?;
    Ok(Duration::new(seconds, rest * NANOSECONDS_PER_MICROSECOND))
}

/// Bytes written as lower-case hex, two digits for each byte.
pub(super) fn hex_bytes_of(value: &Value) -> Result<Vec<u8>, NotOfForm> {
    let digits = value.as_str().ok_or(NotOfForm)?.as_bytes();
    let pairs = digits.chunks_exact(2);
    if !pairs.remainder().is_empty() {
        return Err(NotOfForm);
    }
    pairs
        .map(|pair| {
            let [high, low] = pair else {
                return Err(NotOfForm);
            };
            Ok((hex_digit(*high)? << HEX_DIGIT_BITS) | hex_digit(*low)?)
        })
        .collect()
}

/// The value of one lower-case hex digit.
fn hex_digit(digit: u8) -> Result<u8, NotOfForm> {
    match digit {
        b'0'..=b'9' => Ok(digit - b'0'),
        b'a'..=b'f' => Ok(digit - b'a' + HEX_LETTER_BASE),
        _ => Err(NotOfForm),
    }
}

/// None for JSON null; else the value that `form` reads.
pub(super) fn optional_of<T>(
    value: Value,
    form: impl FnOnce(Value) -> Result<T, NotOfForm>,
) -> Result<Option<T>, NotOfForm> {
    match value {
        Value::Null => Ok(None),
        present @ (Value::Bool(_)
        | Value::Number(_)
        | Value::String(_)
        | Value::Array(_)
        | Value::Object(_)) => form(present).map(Some),
    }
}
