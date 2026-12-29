//! The scalar wire types of the context calls that the shared scalars of the
//! wire do not have: the integer widths of the core fields, raw text slots,
//! cut host texts, float text, instants as plain microseconds, and lists whose
//! count the engine checks.
//!
//! The range of each integer type is the range of the core field that it
//! mirrors (clipped to the JSON integer range). A bound that the engine checks
//! itself stays with the engine, so a call over it answers the refusal of the
//! typed method.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use serde_json::{json, Value};

use crate::catalog::InvalidCallCode;
use crate::core::defaults::ERROR_MESSAGE_MAXIMUM;
use crate::core::workflow::{MAX_WAKE_UP_PRIORITY, MIN_WAKE_UP_PRIORITY};
use crate::operations::wire::read::{ReadFailure, ReadWire, Reader, ShapeCause};
use crate::operations::wire::scalars::{BytesAboveBound, TextAboveBound};
use crate::operations::wire::shape::{ValueSlot, WireShape, WireType, JSON_INTEGER_MAXIMUM};
use crate::operations::wire::write::{WireOut, WriteWire};
use crate::refusal::{BoundedText, CallField, HOST_TEXT_MAXIMUM_BYTES};

/// The most bytes of the text of a float: a sign, 17 significant digits, the
/// point, the exponent mark, its sign and 3 exponent digits, with room to
/// spare.
pub const FLOAT_TEXT_MAXIMUM: usize = 32;

/// Reads the member `name` of the record at `from` as `W`. A missing member is
/// the absent value of `W` when `W` has one.
///
/// Errors: the failure of `W::read`; a shape failure when a required member is
/// missing.
pub fn read_plain_member<W: ReadWire>(from: &Reader<'_>, name: &str) -> Result<W, ReadFailure> {
    match from.optional_member(name)? {
        Some(member) => W::read(&member),
        None => W::read_absent().ok_or_else(|| from.member_missing(name)),
    }
}

/// A record of the context wire that is read as the arguments of a call: a
/// value refusal of a member names the argument that the member states, or no
/// argument for a member that the engine writes.
pub trait ReadArguments: Sized {
    /// The names of the members of the record, in order.
    const MEMBER_NAMES: &'static [&'static str];

    /// Reads the members of the record at `from`.
    ///
    /// Errors: the failure of a member; a value refusal of a member that
    /// states no argument names none.
    fn read_arguments(from: &Reader<'_>) -> Result<Self, ReadFailure>;
}

/// Reads the member `name` of the call at `from` as `W`. A value refusal that
/// names no argument names `argument`, when the member states one. A member
/// that the engine writes (a limit of the task definition, a count of
/// attempts) states none: a refusal of it stays unnamed, and the call answers
/// it as a defect of the client library.
///
/// Errors: the failure of [`read_plain_member`].
pub fn read_argument<W: ReadWire>(
    from: &Reader<'_>,
    name: &str,
    argument: Option<CallField>,
) -> Result<W, ReadFailure> {
    read_plain_member::<W>(from, name).map_err(|failure| match argument {
        Some(field) => failure.in_field(field),
        None => failure,
    })
}

/// Reads the record `W` that the member `name` of the call at `from` holds,
/// as the arguments of the call: its members name their own arguments.
///
/// Errors: a shape failure when the member is missing, holds an unknown
/// member, or is not an object; the failure of a member of `W`.
pub fn read_nested_arguments<W: ReadArguments>(
    from: &Reader<'_>,
    name: &str,
) -> Result<W, ReadFailure> {
    let Some(member) = from.optional_member(name)? else {
        return Err(from.member_missing(name));
    };
    member.only_members(W::MEMBER_NAMES)?;
    W::read_arguments(&member)
}

/// The refusal of an integer outside the range of its core field.
fn outside(from: &Reader<'_>, number: i64, min: i64, max: i64) -> ReadFailure {
    from.refuse(
        InvalidCallCode::CountOutOfRange,
        format!("{number} is outside {min}..={max}"),
    )
}

/// A `smallint` field of the core: a JSON integer in `i16::MIN..=i16::MAX`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Small(pub i16);

impl WireShape for Small {
    const SHAPE: WireType = WireType::Integer {
        min: i16::MIN as i64,
        max: i16::MAX as i64,
    };
}

impl ReadWire for Small {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let number = from.integer()?;
        i16::try_from(number)
            .map(Self)
            .map_err(|_| outside(from, number, i16::MIN.into(), i16::MAX.into()))
    }
}

impl WriteWire for Small {
    fn write(&self, _out: &mut WireOut) -> Value {
        json!(self.0)
    }
}

/// The priority of a task step or a child run: a JSON integer in
/// `MIN_WAKE_UP_PRIORITY..=MAX_WAKE_UP_PRIORITY` (1 to 100, 1 is the highest).
/// A value outside is refused with `CountOutOfRange`; the core never clamps it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StepPriority(pub i16);

impl WireShape for StepPriority {
    const SHAPE: WireType = WireType::Integer {
        min: MIN_WAKE_UP_PRIORITY as i64,
        max: MAX_WAKE_UP_PRIORITY as i64,
    };
}

impl ReadWire for StepPriority {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let number = from.integer()?;
        match i16::try_from(number) {
            Ok(priority) if (MIN_WAKE_UP_PRIORITY..=MAX_WAKE_UP_PRIORITY).contains(&priority) => {
                Ok(Self(priority))
            }
            Ok(_) | Err(_) => Err(outside(
                from,
                number,
                MIN_WAKE_UP_PRIORITY.into(),
                MAX_WAKE_UP_PRIORITY.into(),
            )),
        }
    }
}

impl WriteWire for StepPriority {
    fn write(&self, _out: &mut WireOut) -> Value {
        json!(self.0)
    }
}

/// An `integer` field of the core: a JSON integer in `i32::MIN..=i32::MAX`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Int32(pub i32);

impl WireShape for Int32 {
    const SHAPE: WireType = WireType::Integer {
        min: i32::MIN as i64,
        max: i32::MAX as i64,
    };
}

impl ReadWire for Int32 {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let number = from.integer()?;
        i32::try_from(number)
            .map(Self)
            .map_err(|_| outside(from, number, i32::MIN.into(), i32::MAX.into()))
    }
}

impl WriteWire for Int32 {
    fn write(&self, _out: &mut WireOut) -> Value {
        json!(self.0)
    }
}

/// A `u32` field of the core: a JSON integer in `0..=u32::MAX`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Unsigned32(pub u32);

impl WireShape for Unsigned32 {
    const SHAPE: WireType = WireType::Integer {
        min: 0,
        max: u32::MAX as i64,
    };
}

impl ReadWire for Unsigned32 {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let number = from.integer()?;
        u32::try_from(number)
            .map(Self)
            .map_err(|_| outside(from, number, 0, u32::MAX.into()))
    }
}

impl WriteWire for Unsigned32 {
    fn write(&self, _out: &mut WireOut) -> Value {
        json!(self.0)
    }
}

/// A count of bytes, rows or members (a `usize` field of the core): a JSON
/// integer in `0..=2^53 - 1`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Count(pub usize);

impl WireShape for Count {
    const SHAPE: WireType = WireType::Integer {
        min: 0,
        max: JSON_INTEGER_MAXIMUM,
    };
}

impl ReadWire for Count {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let number = from.integer()?;
        usize::try_from(number)
            .map(Self)
            .map_err(|_| outside(from, number, 0, JSON_INTEGER_MAXIMUM))
    }
}

impl WriteWire for Count {
    fn write(&self, _out: &mut WireOut) -> Value {
        json!(self.0)
    }
}

/// A signed length of time in whole microseconds (the `i64` duration of a
/// timer target): a JSON integer in `-(2^53 - 1)..=2^53 - 1`. The engine
/// refuses a length that is not above zero, as it does for the typed method.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SignedMicros(pub i64);

impl WireShape for SignedMicros {
    const SHAPE: WireType = WireType::Integer {
        min: -JSON_INTEGER_MAXIMUM,
        max: JSON_INTEGER_MAXIMUM,
    };
}

impl ReadWire for SignedMicros {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        from.integer().map(Self)
    }
}

impl WriteWire for SignedMicros {
    fn write(&self, _out: &mut WireOut) -> Value {
        json!(self.0)
    }
}

/// An instant that the core holds as whole microseconds since the Unix epoch
/// (an `i64` field named `*_micros`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EpochMicros(pub i64);

impl WireShape for EpochMicros {
    const SHAPE: WireType = WireType::EpochMicros;
}

impl ReadWire for EpochMicros {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        from.integer().map(Self)
    }
}

impl WriteWire for EpochMicros {
    fn write(&self, _out: &mut WireOut) -> Value {
        json!(self.0)
    }
}

/// The number by which a host names a held record slot: a JSON integer in
/// `1..=2^53 - 1`. The core gives the number; a host only echoes it, so a
/// number outside the range is a shape failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SlotNumber(pub u64);

impl WireShape for SlotNumber {
    const SHAPE: WireType = WireType::Integer {
        min: 1,
        max: JSON_INTEGER_MAXIMUM,
    };
}

impl ReadWire for SlotNumber {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let number = from.integer()?;
        match u64::try_from(number) {
            Ok(number) if number >= 1 => Ok(Self(number)),
            Ok(_) | Err(_) => Err(from.shape(ShapeCause::IntegerOutsideWireRange)),
        }
    }
}

impl WriteWire for SlotNumber {
    fn write(&self, _out: &mut WireOut) -> Value {
        json!(self.0)
    }
}

/// A text that is not user data in a raw slot (SQL, a statement parameter, a
/// run-limit key text, the stored options of a task): at most `MAX` bytes of
/// UTF-8, never parsed as JSON. Only [`TextSlot::new`] and the reader of the
/// wire make one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TextSlot<const MAX: usize>(pub(crate) String);

impl<const MAX: usize> TextSlot<MAX> {
    /// The text `text`.
    ///
    /// Errors: [`BytesAboveBound`] for a text above `MAX` bytes (the reader
    /// refuses a longer slot with `BYTE_SIZE_OUT_OF_RANGE`).
    pub fn new(text: String) -> Result<Self, BytesAboveBound> {
        match text.len() > MAX {
            true => Err(BytesAboveBound {
                bytes: text.len(),
                maximum: MAX,
            }),
            false => Ok(Self(text)),
        }
    }

    /// The text.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl<const MAX: usize> WireShape for TextSlot<MAX> {
    const SHAPE: WireType = WireType::Slot {
        kind: ValueSlot::RawBytes,
        max_bytes: MAX,
    };
}

impl<const MAX: usize> ReadWire for TextSlot<MAX> {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let bytes = from.slot(MAX)?;
        std::str::from_utf8(bytes)
            .map(|text| Self(text.to_owned()))
            .map_err(|_| from.shape(ShapeCause::SlotNotUtf8))
    }
}

impl<const MAX: usize> WriteWire for TextSlot<MAX> {
    fn write(&self, out: &mut WireOut) -> Value {
        out.slot(self.0.as_bytes())
    }
}

/// A text from a host or from the core that is cut to
/// [`HOST_TEXT_MAXIMUM_BYTES`] on a character boundary, never refused (the
/// texts of a raised compute function, the detail of a failure).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HostText(pub BoundedText);

impl HostText {
    /// The cut form of `text`. Pure.
    pub fn of(text: &str) -> Self {
        Self(BoundedText::new(text))
    }
}

impl WireShape for HostText {
    const SHAPE: WireType = WireType::Text {
        max_bytes: HOST_TEXT_MAXIMUM_BYTES,
    };
}

impl ReadWire for HostText {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        from.text().map(Self::of)
    }
}

impl WriteWire for HostText {
    fn write(&self, _out: &mut WireOut) -> Value {
        Value::String(self.0.as_str().to_owned())
    }
}

/// The message of an error that a body or a server gave: at most
/// [`ERROR_MESSAGE_MAXIMUM`] bytes. It is no argument of a call, so it can hold
/// each character; the write of a stored message replaces a NUL character.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MessageText(pub String);

impl WireShape for MessageText {
    const SHAPE: WireType = WireType::Text {
        max_bytes: ERROR_MESSAGE_MAXIMUM,
    };
}

impl ReadWire for MessageText {
    /// Errors: `TEXT_SIZE_OUT_OF_RANGE` above the bound.
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let text = from.text()?;
        match text.len() > ERROR_MESSAGE_MAXIMUM {
            true => {
                let refused = TextAboveBound {
                    bytes: text.len(),
                    maximum: ERROR_MESSAGE_MAXIMUM,
                };
                Err(from.refuse(refused.invalid_call(), refused.to_string()))
            }
            false => Ok(Self(text.to_owned())),
        }
    }
}

impl WriteWire for MessageText {
    fn write(&self, _out: &mut WireOut) -> Value {
        Value::String(self.0.clone())
    }
}

/// A float (`f64`) as text: Rust's shortest exponent form (`1.5e0`), or
/// `NaN`, `inf`, `-inf`. JSON numbers do not hold the non-finite values.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct FloatText(pub f64);

impl WireShape for FloatText {
    const SHAPE: WireType = WireType::Text {
        max_bytes: FLOAT_TEXT_MAXIMUM,
    };
}

impl ReadWire for FloatText {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        from.text()?
            .parse::<f64>()
            .map(Self)
            .map_err(|_| from.shape(ShapeCause::DecimalTextMalformed))
    }
}

impl WriteWire for FloatText {
    fn write(&self, _out: &mut WireOut) -> Value {
        Value::String(format!("{:e}", self.0))
    }
}

/// A list whose count bound the engine checks (`stop_steps`, the members of a
/// wait, the end hooks of a step). The shape states the bound `MAX`; the
/// reader passes every count to the engine, so a call over the bound answers
/// the refusal of the typed method. The metadata bound limits the bytes.
#[derive(Debug, Clone, PartialEq)]
pub struct EngineList<T, const MAX: usize>(pub Vec<T>);

impl<T: WireShape, const MAX: usize> WireShape for EngineList<T, MAX> {
    const SHAPE: WireType = WireType::List {
        item: &T::SHAPE,
        max_items: MAX,
    };
}

impl<T: ReadWire, const MAX: usize> ReadWire for EngineList<T, MAX> {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        from.items()?
            .iter()
            .map(T::read)
            .collect::<Result<Vec<T>, ReadFailure>>()
            .map(Self)
    }
}

impl<T: WriteWire, const MAX: usize> WriteWire for EngineList<T, MAX> {
    fn write(&self, out: &mut WireOut) -> Value {
        Value::Array(self.0.iter().map(|item| item.write(out)).collect())
    }
}

/// A record with no members: `{}` (the answer of a call that has no value).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NoMembers;

impl WireShape for NoMembers {
    const SHAPE: WireType = WireType::Record(&[]);
}

impl ReadWire for NoMembers {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        from.only_members(&[]).map(|()| Self)
    }
}

impl WriteWire for NoMembers {
    fn write(&self, _out: &mut WireOut) -> Value {
        json!({})
    }
}
