//! The scalar types of the wire: texts, integers, instants, ids, slots, lists.
//!
//! Each type states its bound once, in its type parameters. The reader refuses
//! a value above its bound with the v9 code of the bound.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use bytes::Bytes;
use chrono::{DateTime, TimeZone, Utc};
use serde_json::{json, Value};
use uuid::Uuid;

use crate::catalog::InvalidCallCode;
use crate::core::codec::{check_user_value_text, JsonText, MAX_VALUE_JSON_DEPTH};
use crate::core::history::identity::key_text::{
    canonical_key_text, CanonicalKeyText, KeyTextRefusal,
};
use crate::operations::wire::read::{ReadFailure, ReadWire, Reader, ShapeCause};
use crate::operations::wire::shape::{
    Presence, ValueSlot, WireShape, WireType, JSON_INTEGER_MAXIMUM,
};
use crate::operations::wire::write::{WireOut, WriteWire};
use crate::refusal::{RegisteredName, RunId, TaskRunId, TextHasNul, WorkflowRunId};
use crate::values::STORED_VALUE_MAXIMUM;
use crate::values::{StrictJsonError, UserValueRefused};

impl WireShape for bool {
    const SHAPE: WireType = WireType::Bool;
}

impl ReadWire for bool {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        from.boolean()
    }
}

impl WriteWire for bool {
    fn write(&self, _out: &mut WireOut) -> Value {
        Value::Bool(*self)
    }
}

/// A text above the bound of its type. The reader of the wire refuses it
/// with `TEXT_SIZE_OUT_OF_RANGE`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("{bytes} bytes are above the bound of {maximum}")]
pub struct TextAboveBound {
    pub bytes: usize,
    pub maximum: usize,
}

impl TextAboveBound {
    /// The `InvalidCall` code of the refusal.
    pub const fn invalid_call(&self) -> InvalidCallCode {
        InvalidCallCode::TextSizeOutOfRange
    }
}

/// Why a text is not a [`Text`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum TextRefused {
    /// The text is above the bound of its type: `TEXT_SIZE_OUT_OF_RANGE`.
    #[error(transparent)]
    AboveBound(TextAboveBound),
    /// The text has a NUL character: `TEXT_HAS_NUL`.
    #[error(transparent)]
    HasNul(TextHasNul),
}

impl TextRefused {
    /// The `InvalidCall` code of the refusal. Pure.
    pub const fn invalid_call(&self) -> InvalidCallCode {
        match self {
            Self::AboveBound(refused) => refused.invalid_call(),
            Self::HasNul(refused) => refused.invalid_call(),
        }
    }
}

/// An integer outside the range of its type. The reader of the wire refuses
/// it with `COUNT_OUT_OF_RANGE`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("{given} is outside {minimum}..={maximum}")]
pub struct IntegerOutsideRange {
    pub given: i64,
    pub minimum: i64,
    pub maximum: i64,
}

impl IntegerOutsideRange {
    /// The `InvalidCall` code of the refusal.
    pub const fn invalid_call(&self) -> InvalidCallCode {
        InvalidCallCode::CountOutOfRange
    }
}

/// A length of time above the bound of its type. The reader of the wire
/// refuses it with `DURATION_OUT_OF_RANGE`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("{micros} microseconds are outside 0..={maximum}")]
pub struct DurationAboveBound {
    pub micros: u128,
    pub maximum: i64,
}

impl DurationAboveBound {
    /// The `InvalidCall` code of the refusal.
    pub const fn invalid_call(&self) -> InvalidCallCode {
        InvalidCallCode::DurationOutOfRange
    }
}

/// A list above the bound of its type. The reader of the wire refuses it
/// with `COUNT_OUT_OF_RANGE`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("{items} items are above the bound of {maximum}")]
pub struct ItemsAboveBound {
    pub items: usize,
    pub maximum: usize,
}

impl ItemsAboveBound {
    /// The `InvalidCall` code of the refusal.
    pub const fn invalid_call(&self) -> InvalidCallCode {
        InvalidCallCode::CountOutOfRange
    }
}

/// Bytes above the bound of their slot. The reader of the wire refuses them
/// with `BYTE_SIZE_OUT_OF_RANGE`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("{bytes} bytes are above the bound of {maximum}")]
pub struct BytesAboveBound {
    pub bytes: usize,
    pub maximum: usize,
}

impl BytesAboveBound {
    /// The `InvalidCall` code of the refusal.
    pub const fn invalid_call(&self) -> InvalidCallCode {
        InvalidCallCode::ByteSizeOutOfRange
    }
}

/// Why a text is not a user value of a value slot.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum UserJsonRefused {
    /// The text is above [`STORED_VALUE_MAXIMUM`] bytes: `VALUE_TOO_LARGE`.
    #[error(transparent)]
    AboveBound(BytesAboveBound),
    /// The text is not strict JSON: `INPUT_NOT_JSON`.
    #[error(transparent)]
    NotJson(StrictJsonError),
    /// The JSON is not a user value (a reserved key, a depth above the
    /// bound): `INPUT_REFUSED`.
    #[error(transparent)]
    NotUserValue(UserValueRefused),
}

impl UserJsonRefused {
    /// The `InvalidCall` code of the refusal.
    pub const fn invalid_call(&self) -> InvalidCallCode {
        match self {
            Self::AboveBound(_) => InvalidCallCode::ValueTooLarge,
            Self::NotJson(_) => InvalidCallCode::InputNotJson,
            Self::NotUserValue(_) => InvalidCallCode::InputRefused,
        }
    }
}

/// The value refusal of `refused` at the member of `from`. Pure.
fn bound_refusal(
    from: &Reader<'_>,
    code: InvalidCallCode,
    refused: &impl std::fmt::Display,
) -> ReadFailure {
    from.refuse(code, refused.to_string())
}

/// A text of at most `MAX` UTF-8 bytes with no NUL character. Only [`Text::new`] and the reader of
/// the wire make one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Text<const MAX: usize>(pub(crate) String);

impl<const MAX: usize> Text<MAX> {
    /// The text `text`.
    ///
    /// Errors: [`TextRefused`] for a text above `MAX` bytes, or a text with a
    /// NUL character.
    pub fn new(text: String) -> Result<Self, TextRefused> {
        if text.len() > MAX {
            return Err(TextRefused::AboveBound(TextAboveBound {
                bytes: text.len(),
                maximum: MAX,
            }));
        }
        match TextHasNul::check(&text) {
            Ok(()) => Ok(Self(text)),
            Err(refused) => Err(TextRefused::HasNul(refused)),
        }
    }

    /// The text.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl<const MAX: usize> WireShape for Text<MAX> {
    const SHAPE: WireType = WireType::Text { max_bytes: MAX };
}

impl<const MAX: usize> ReadWire for Text<MAX> {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        Self::new(from.text()?.to_owned())
            .map_err(|refused| bound_refusal(from, refused.invalid_call(), &refused))
    }
}

impl<const MAX: usize> WriteWire for Text<MAX> {
    fn write(&self, _out: &mut WireOut) -> Value {
        Value::String(self.0.clone())
    }
}

impl<const MAX: usize> From<Text<MAX>> for String {
    fn from(text: Text<MAX>) -> Self {
        text.0
    }
}

/// The value of `given` in `MIN..=MAX`. Pure.
const fn in_range<const MIN: i64, const MAX: i64>(given: i64) -> Result<i64, IntegerOutsideRange> {
    match given >= MIN && given <= MAX {
        true => Ok(given),
        false => Err(IntegerOutsideRange {
            given,
            minimum: MIN,
            maximum: MAX,
        }),
    }
}

/// An integer inside `MIN..=MAX` (both inside the JSON integer range). Only
/// [`Int::new`] and the reader of the wire make one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Int<const MIN: i64, const MAX: i64>(pub(crate) i64);

impl<const MIN: i64, const MAX: i64> Int<MIN, MAX> {
    /// The integer `given`.
    ///
    /// Errors: [`IntegerOutsideRange`] for an integer outside `MIN..=MAX`.
    pub const fn new(given: i64) -> Result<Self, IntegerOutsideRange> {
        match in_range::<MIN, MAX>(given) {
            Ok(value) => Ok(Self(value)),
            Err(refused) => Err(refused),
        }
    }

    /// The integer.
    pub const fn get(self) -> i64 {
        self.0
    }
}

impl<const MIN: i64, const MAX: i64> WireShape for Int<MIN, MAX> {
    const SHAPE: WireType = WireType::Integer { min: MIN, max: MAX };
}

impl<const MIN: i64, const MAX: i64> ReadWire for Int<MIN, MAX> {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        Self::new(from.integer()?)
            .map_err(|refused| bound_refusal(from, refused.invalid_call(), &refused))
    }
}

impl<const MIN: i64, const MAX: i64> WriteWire for Int<MIN, MAX> {
    fn write(&self, _out: &mut WireOut) -> Value {
        json!(self.0)
    }
}

/// An integer inside `MIN..=MAX` that can pass `2^53 - 1`: decimal text on
/// the wire. Only [`Decimal::new`] and the reader of the wire make one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Decimal<const MIN: i64, const MAX: i64>(pub(crate) i64);

impl<const MIN: i64, const MAX: i64> Decimal<MIN, MAX> {
    /// The integer `given`.
    ///
    /// Errors: [`IntegerOutsideRange`] for an integer outside `MIN..=MAX`.
    pub const fn new(given: i64) -> Result<Self, IntegerOutsideRange> {
        match in_range::<MIN, MAX>(given) {
            Ok(value) => Ok(Self(value)),
            Err(refused) => Err(refused),
        }
    }

    /// The integer.
    pub const fn get(self) -> i64 {
        self.0
    }
}

impl<const MIN: i64, const MAX: i64> WireShape for Decimal<MIN, MAX> {
    const SHAPE: WireType = WireType::DecimalText { min: MIN, max: MAX };
}

impl<const MIN: i64, const MAX: i64> ReadWire for Decimal<MIN, MAX> {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        Self::new(from.decimal()?)
            .map_err(|refused| bound_refusal(from, refused.invalid_call(), &refused))
    }
}

impl<const MIN: i64, const MAX: i64> WriteWire for Decimal<MIN, MAX> {
    fn write(&self, _out: &mut WireOut) -> Value {
        Value::String(self.0.to_string())
    }
}

impl WireShape for Uuid {
    const SHAPE: WireType = WireType::Uuid;
}

impl ReadWire for Uuid {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let text = from.text()?;
        let parsed = Uuid::parse_str(text).map_err(|_| from.shape(ShapeCause::UuidMalformed))?;
        match parsed.hyphenated().to_string() == text {
            true => Ok(parsed),
            false => Err(from.shape(ShapeCause::UuidMalformed)),
        }
    }
}

impl WriteWire for Uuid {
    fn write(&self, _out: &mut WireOut) -> Value {
        Value::String(self.hyphenated().to_string())
    }
}

impl WireShape for DateTime<Utc> {
    const SHAPE: WireType = WireType::EpochMicros;
}

impl ReadWire for DateTime<Utc> {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let micros = from.wide_integer()?;
        match instant_of_micros(micros) {
            Ok(instant) => Ok(instant),
            Err(refused) => Err(from.refuse(refused.invalid_call(), refused.to_string())),
        }
    }
}

impl WriteWire for DateTime<Utc> {
    fn write(&self, _out: &mut WireOut) -> Value {
        json!(self.timestamp_micros())
    }
}

/// An instant that the wire cannot carry. The reader of the wire refuses it
/// with the code of [`InstantRefused::invalid_call`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum InstantRefused {
    /// The instant has a part below one microsecond.
    #[error("the instant has a part below one microsecond")]
    PartBelowMicrosecond,
    /// The instant is before the Unix epoch, the lower bound of the wire.
    #[error("{micros} microseconds since the epoch are before the Unix epoch")]
    BeforeMinimum { micros: i64 },
    /// The instant is above the upper bound of the wire, about the year 2255.
    #[error("{micros} microseconds since the epoch are above {JSON_INTEGER_MAXIMUM}")]
    AboveMaximum { micros: i64 },
}

impl InstantRefused {
    /// The `InvalidCall` code of the refusal: `TIME_BEFORE_MINIMUM` below the
    /// epoch, `DUE_TIME_OVER_MAXIMUM` above the upper bound and
    /// `TIME_NOT_WHOLE_MICROSECONDS` for a part below one microsecond.
    pub const fn invalid_call(&self) -> InvalidCallCode {
        match self {
            Self::BeforeMinimum { .. } => InvalidCallCode::TimeBeforeMinimum,
            Self::AboveMaximum { .. } => InvalidCallCode::DueTimeOverMaximum,
            Self::PartBelowMicrosecond => InvalidCallCode::TimeNotWholeMicroseconds,
        }
    }
}

/// Whether every client can read the time `at`. The TypeScript client reads the
/// microseconds of a time from a JSON integer, so the latest time is the one of
/// [`JSON_INTEGER_MAXIMUM`], in the year 2255. An answer with a later time
/// cannot be read there, so no call may make one. Pure.
pub(crate) fn every_client_reads(at: DateTime<Utc>) -> bool {
    at <= latest_readable_time()
}

/// The latest time of [`every_client_reads`]. Pure.
pub(crate) fn latest_readable_time() -> DateTime<Utc> {
    DateTime::from_timestamp_micros(JSON_INTEGER_MAXIMUM)
        .expect("the year 2255 is inside the range of a time")
}

/// The instant of `micros` whole microseconds since the Unix epoch.
///
/// Errors: [`InstantRefused::BeforeMinimum`] for a count below 0;
/// [`InstantRefused::AboveMaximum`] for a count above the wire maximum. Pure.
pub fn instant_of_micros(micros: i64) -> Result<DateTime<Utc>, InstantRefused> {
    match micros {
        i64::MIN..=-1 => Err(InstantRefused::BeforeMinimum { micros }),
        0..=JSON_INTEGER_MAXIMUM => Utc
            .timestamp_micros(micros)
            .single()
            .ok_or(InstantRefused::AboveMaximum { micros }),
        _ => Err(InstantRefused::AboveMaximum { micros }),
    }
}

/// The whole microseconds since the Unix epoch of `instant`. A client writes
/// an instant with it, so no part below one microsecond is cut off.
///
/// Errors: [`InstantRefused`] for a part below one microsecond, or a time
/// outside the wire range. Pure.
pub fn micros_of_instant(instant: DateTime<Utc>) -> Result<i64, InstantRefused> {
    match instant.timestamp_subsec_nanos() % 1_000 {
        0 => {
            let micros = instant.timestamp_micros();
            instant_of_micros(micros).map(|_| micros)
        }
        _ => Err(InstantRefused::PartBelowMicrosecond),
    }
}

/// A length of time of at most `MAX_MICROS` microseconds. Only [`Span::new`]
/// and the reader of the wire make one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Span<const MAX_MICROS: i64>(pub(crate) Duration);

impl<const MAX_MICROS: i64> Span<MAX_MICROS> {
    /// The length `length`, with no part cut off.
    ///
    /// Errors: [`LengthRefused::PartBelowMicrosecond`] for a part below one
    /// microsecond; [`LengthRefused::AboveBound`] above `MAX_MICROS`. Pure.
    pub fn new(length: Duration) -> Result<Self, LengthRefused> {
        match length.subsec_nanos() % 1_000 {
            0 => (),
            _ => return Err(LengthRefused::PartBelowMicrosecond),
        }
        match length.as_micros() > u128::from(MAX_MICROS.unsigned_abs()) {
            true => Err(LengthRefused::AboveBound {
                micros: length.as_micros(),
                maximum: MAX_MICROS,
            }),
            false => Ok(Self(length)),
        }
    }

    /// The length.
    pub const fn get(self) -> Duration {
        self.0
    }
}

impl<const MAX_MICROS: i64> WireShape for Span<MAX_MICROS> {
    const SHAPE: WireType = WireType::Micros {
        min: 0,
        max: MAX_MICROS,
    };
}

impl<const MAX_MICROS: i64> ReadWire for Span<MAX_MICROS> {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let micros = from.wide_integer()?;
        match u64::try_from(micros) {
            Ok(micros) => Self::new(Duration::from_micros(micros))
                .map_err(|refused| bound_refusal(from, refused.invalid_call(), &refused)),
            Err(_) => Err(from.refuse(
                InvalidCallCode::DurationOutOfRange,
                format!("{micros} microseconds are outside 0..={MAX_MICROS}"),
            )),
        }
    }
}

/// A length of time that the wire cannot carry. The reader of the wire
/// refuses it with the code of [`LengthRefused::invalid_call`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum LengthRefused {
    /// The length has a part below one microsecond.
    #[error("the length has a part below one microsecond")]
    PartBelowMicrosecond,
    /// The length is above the bound of its type.
    #[error("{micros} microseconds are above the bound of {maximum}")]
    AboveBound { micros: u128, maximum: i64 },
}

impl LengthRefused {
    /// The `InvalidCall` code of the refusal: `DURATION_OUT_OF_RANGE` above
    /// the bound, `DURATION_NOT_WHOLE_MICROSECONDS` for a part below one
    /// microsecond.
    pub const fn invalid_call(&self) -> InvalidCallCode {
        match self {
            Self::AboveBound { .. } => InvalidCallCode::DurationOutOfRange,
            Self::PartBelowMicrosecond => InvalidCallCode::DurationNotWholeMicroseconds,
        }
    }
}

impl<const MAX_MICROS: i64> WriteWire for Span<MAX_MICROS> {
    /// A length above `i64::MAX` microseconds writes as `i64::MAX`, which the
    /// reader refuses: a length is never changed into one inside its bound.
    fn write(&self, _out: &mut WireOut) -> Value {
        json!(i64::try_from(self.0.as_micros()).unwrap_or(i64::MAX))
    }
}

impl<T: WireShape> WireShape for Option<T> {
    const SHAPE: WireType = WireType::Optional(&T::SHAPE);
    const PRESENCE: Presence = Presence::Optional;
}

impl<T: ReadWire> ReadWire for Option<T> {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        match from.is_null() {
            true => Ok(None),
            false => T::read(from).map(Some),
        }
    }

    fn read_absent() -> Option<Self> {
        Some(None)
    }
}

impl<T: WriteWire> WriteWire for Option<T> {
    fn write(&self, out: &mut WireOut) -> Value {
        match self {
            Some(value) => value.write(out),
            None => Value::Null,
        }
    }
}

impl<T: WireShape> WireShape for Box<T> {
    const SHAPE: WireType = T::SHAPE;
    const PRESENCE: Presence = T::PRESENCE;
}

impl<T: ReadWire> ReadWire for Box<T> {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        T::read(from).map(Box::new)
    }

    fn read_absent() -> Option<Self> {
        T::read_absent().map(Box::new)
    }
}

impl<T: WriteWire> WriteWire for Box<T> {
    fn write(&self, out: &mut WireOut) -> Value {
        self.as_ref().write(out)
    }
}

/// A list of at most `MAX` items. Only [`Items::new`] and the reader of the
/// wire make one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Items<T, const MAX: usize>(pub(crate) Vec<T>);

impl<T, const MAX: usize> Items<T, MAX> {
    /// The list `items`.
    ///
    /// Errors: [`ItemsAboveBound`] for a list of more than `MAX` items.
    pub fn new(items: Vec<T>) -> Result<Self, ItemsAboveBound> {
        match items.len() > MAX {
            true => Err(ItemsAboveBound {
                items: items.len(),
                maximum: MAX,
            }),
            false => Ok(Self(items)),
        }
    }

    /// The items.
    pub fn items(&self) -> &[T] {
        &self.0
    }

    /// The items, owned.
    pub fn into_items(self) -> Vec<T> {
        self.0
    }
}

impl<T: WireShape, const MAX: usize> WireShape for Items<T, MAX> {
    const SHAPE: WireType = WireType::List {
        item: &T::SHAPE,
        max_items: MAX,
    };
}

impl<T: ReadWire, const MAX: usize> ReadWire for Items<T, MAX> {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let readers = from.items()?;
        if readers.len() > MAX {
            let refused = ItemsAboveBound {
                items: readers.len(),
                maximum: MAX,
            };
            return Err(bound_refusal(from, refused.invalid_call(), &refused));
        }
        readers
            .iter()
            .enumerate()
            .map(|(index, item)| T::read(item).map_err(|failure| failure.in_item(index)))
            .collect::<Result<Vec<T>, ReadFailure>>()
            .map(Self)
    }
}

impl<T: WriteWire, const MAX: usize> WriteWire for Items<T, MAX> {
    fn write(&self, out: &mut WireOut) -> Value {
        Value::Array(self.0.iter().map(|item| item.write(out)).collect())
    }
}

/// A user value: plain JSON text in a value slot, checked as a user value.
/// Bounded by `STORED_VALUE_MAXIMUM`. The bytes are the checked JSON text.
/// Only [`UserJson::new`] and the reader of the wire make one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UserJson(pub(crate) Bytes);

impl UserJson {
    /// The user value of the JSON text `text`.
    ///
    /// Errors: [`UserJsonRefused`] for a text above the bound, a text that
    /// is not strict JSON, and JSON that is not a user value.
    pub fn new(text: String) -> Result<Self, UserJsonRefused> {
        check_stored_length(text.len())?;
        Self::of_text(&JsonText::parse_owned(text).map_err(UserJsonRefused::NotJson)?)
    }

    /// The user value of the checked text `text`, which shares its bytes.
    /// Reads no byte of it.
    ///
    /// Errors: [`UserJsonRefused`] for a text above the bound, and for JSON
    /// that is not a user value.
    pub fn of_text(text: &JsonText) -> Result<Self, UserJsonRefused> {
        check_stored_length(text.get().len())?;
        check_user_value_text(text, MAX_VALUE_JSON_DEPTH).map_err(UserJsonRefused::NotUserValue)?;
        Ok(Self(text.shared_bytes()))
    }

    /// The checked JSON text, as bytes.
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    /// The checked JSON text, as owned bytes. Copies them only when another
    /// owner of the bytes is alive.
    pub fn into_bytes(self) -> Vec<u8> {
        Vec::from(self.0)
    }
}

/// Refuse a text of `bytes` bytes above [`STORED_VALUE_MAXIMUM`]. Pure.
fn check_stored_length(bytes: usize) -> Result<(), UserJsonRefused> {
    match bytes > STORED_VALUE_MAXIMUM {
        true => Err(UserJsonRefused::AboveBound(BytesAboveBound {
            bytes,
            maximum: STORED_VALUE_MAXIMUM,
        })),
        false => Ok(()),
    }
}

impl WireShape for UserJson {
    const SHAPE: WireType = WireType::Slot {
        kind: ValueSlot::UserJson,
        max_bytes: STORED_VALUE_MAXIMUM,
    };
}

impl ReadWire for UserJson {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        if let Some(checked) = from.kept_value() {
            return Ok(Self(checked.clone()));
        }
        let bytes = from.value_slot(STORED_VALUE_MAXIMUM)?;
        let text = std::str::from_utf8(bytes).map_err(|_| from.shape(ShapeCause::SlotNotUtf8))?;
        Self::new(text.to_owned())
            .map_err(|refused| bound_refusal(from, refused.invalid_call(), &refused))
    }
}

impl WriteWire for UserJson {
    fn write(&self, out: &mut WireOut) -> Value {
        out.user_value(&self.0)
    }
}

/// The canonical key text of an input-field run limit in a value slot. It
/// holds the plain JSON text of a JSON string or of a signed 64-bit integer,
/// in its canonical spelling. Only [`KeyTextWire::new`] and the reader of the
/// wire make one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyTextWire(pub CanonicalKeyText);

impl KeyTextWire {
    /// The canonical key text of the JSON text `bytes`.
    ///
    /// Errors: [`KeyTextRefusal`] for bytes that are not strict JSON, or that
    /// hold a value that is neither a JSON string nor a signed 64-bit integer.
    pub fn new(bytes: &[u8]) -> Result<Self, KeyTextRefusal> {
        canonical_key_text(bytes).map(Self)
    }

    /// The canonical key text bytes.
    pub fn as_bytes(&self) -> &[u8] {
        self.0.as_bytes()
    }

    /// The canonical key text bytes, owned.
    pub fn into_bytes(self) -> Vec<u8> {
        self.0.into_bytes()
    }
}

impl WireShape for KeyTextWire {
    const SHAPE: WireType = WireType::Slot {
        kind: ValueSlot::UserJson,
        max_bytes: STORED_VALUE_MAXIMUM,
    };
}

impl ReadWire for KeyTextWire {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let bytes = from.value_slot(STORED_VALUE_MAXIMUM)?;
        let text = std::str::from_utf8(bytes).map_err(|_| from.shape(ShapeCause::SlotNotUtf8))?;
        Self::new(text.as_bytes()).map_err(|refused| {
            from.refuse(
                InvalidCallCode::InputRefused,
                format!("the run limit key value: {refused}"),
            )
        })
    }
}

impl WriteWire for KeyTextWire {
    fn write(&self, out: &mut WireOut) -> Value {
        out.slot(self.as_bytes())
    }
}

/// Raw bytes of at most `MAX` bytes in a value slot, never parsed. Only
/// [`RawBytes::new`] and the reader of the wire make one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawBytes<const MAX: usize>(pub(crate) Vec<u8>);

impl<const MAX: usize> RawBytes<MAX> {
    /// The bytes `bytes`.
    ///
    /// Errors: [`BytesAboveBound`] for more than `MAX` bytes.
    pub fn new(bytes: Vec<u8>) -> Result<Self, BytesAboveBound> {
        match bytes.len() > MAX {
            true => Err(BytesAboveBound {
                bytes: bytes.len(),
                maximum: MAX,
            }),
            false => Ok(Self(bytes)),
        }
    }

    /// The bytes.
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    /// The bytes, owned.
    pub fn into_bytes(self) -> Vec<u8> {
        self.0
    }
}

impl<const MAX: usize> WireShape for RawBytes<MAX> {
    const SHAPE: WireType = WireType::Slot {
        kind: ValueSlot::RawBytes,
        max_bytes: MAX,
    };
}

impl<const MAX: usize> ReadWire for RawBytes<MAX> {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        from.slot(MAX).map(|bytes| Self(bytes.to_vec()))
    }
}

impl<const MAX: usize> WriteWire for RawBytes<MAX> {
    fn write(&self, out: &mut WireOut) -> Value {
        out.slot(&self.0)
    }
}

/// An integer of a `smallint` column inside `MIN..=MAX` (a priority, a count
/// of retention days). Only [`SmallInt::new`] and the reader of the wire
/// make one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SmallInt<const MIN: i16, const MAX: i16>(pub(crate) i16);

impl<const MIN: i16, const MAX: i16> SmallInt<MIN, MAX> {
    /// The integer `given`.
    ///
    /// Errors: [`IntegerOutsideRange`] for an integer outside `MIN..=MAX`.
    pub const fn new(given: i16) -> Result<Self, IntegerOutsideRange> {
        match given >= MIN && given <= MAX {
            true => Ok(Self(given)),
            false => Err(IntegerOutsideRange {
                given: given as i64,
                minimum: MIN as i64,
                maximum: MAX as i64,
            }),
        }
    }

    /// The integer.
    pub const fn get(self) -> i16 {
        self.0
    }
}

impl<const MIN: i16, const MAX: i16> WireShape for SmallInt<MIN, MAX> {
    const SHAPE: WireType = WireType::Integer {
        min: MIN as i64,
        max: MAX as i64,
    };
}

impl<const MIN: i16, const MAX: i16> ReadWire for SmallInt<MIN, MAX> {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let number = from.integer()?;
        let refused = IntegerOutsideRange {
            given: number,
            minimum: i64::from(MIN),
            maximum: i64::from(MAX),
        };
        match i16::try_from(number).map(Self::new) {
            Ok(Ok(value)) => Ok(value),
            Ok(Err(_)) | Err(_) => Err(bound_refusal(from, refused.invalid_call(), &refused)),
        }
    }
}

impl<const MIN: i16, const MAX: i16> WriteWire for SmallInt<MIN, MAX> {
    fn write(&self, _out: &mut WireOut) -> Value {
        json!(self.0)
    }
}

impl WireShape for TaskRunId {
    const SHAPE: WireType = WireType::Uuid;
}

impl ReadWire for TaskRunId {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        Uuid::read(from).map(TaskRunId::new)
    }
}

impl WriteWire for TaskRunId {
    fn write(&self, out: &mut WireOut) -> Value {
        self.uuid().write(out)
    }
}

impl WireShape for WorkflowRunId {
    const SHAPE: WireType = WireType::Uuid;
}

impl ReadWire for WorkflowRunId {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        Uuid::read(from).map(WorkflowRunId::new)
    }
}

impl WriteWire for WorkflowRunId {
    fn write(&self, out: &mut WireOut) -> Value {
        self.uuid().write(out)
    }
}

/// The kind of a run on the wire.
const RUN_KINDS: &[&str] = &["task", "workflow"];

impl WireShape for RunId {
    const SHAPE: WireType = WireType::Record(&[
        crate::operations::wire::shape::WireField {
            name: "kind",
            ty: WireType::Choice(RUN_KINDS),
            presence: Presence::Required,
        },
        crate::operations::wire::shape::WireField {
            name: "id",
            ty: WireType::Uuid,
            presence: Presence::Required,
        },
    ]);
}

impl WriteWire for RunId {
    fn write(&self, _out: &mut WireOut) -> Value {
        match self {
            RunId::Task(id) => json!({"kind": "task", "id": id.uuid().hyphenated().to_string()}),
            RunId::Workflow(id) => {
                json!({"kind": "workflow", "id": id.uuid().hyphenated().to_string()})
            }
        }
    }
}

impl ReadWire for RunId {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        from.only_members(&["kind", "id"])?;
        let kind = from.member("kind")?;
        let id = Uuid::read(&from.member("id")?)?;
        match kind.text()? {
            "task" => Ok(RunId::Task(TaskRunId::new(id))),
            "workflow" => Ok(RunId::Workflow(WorkflowRunId::new(id))),
            _ => Err(kind.shape(ShapeCause::VariantUnknown)),
        }
    }
}

impl WireShape for RegisteredName {
    const SHAPE: WireType = WireType::Text {
        max_bytes: crate::core::defaults::DEFINITION_NAME_MAX_BYTES,
    };
}

impl ReadWire for RegisteredName {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        RegisteredName::new(from.text()?.to_owned())
            .map_err(|refused| from.refuse(refused.invalid_call(), refused.to_string()))
    }
}

impl WriteWire for RegisteredName {
    fn write(&self, _out: &mut WireOut) -> Value {
        Value::String(self.as_str().to_owned())
    }
}

#[cfg(test)]
mod tests;
