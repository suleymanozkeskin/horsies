//! The reader of call metadata: typed members with the path of a failure.
//!
//! A [`Reader`] points at one JSON value of the metadata and knows its path
//! (`args.items[3].key`). A read failure is one of two kinds:
//! - [`ReadFailure::Shape`]: the metadata is not what a generated encoder
//!   writes (a missing member, a wrong JSON type, an unknown member). It is a
//!   defect of the client library, so it is never a refusal.
//! - [`ReadFailure::Value`]: the shape is right and the value is outside its
//!   v9 bound. It is a refusal, `InvalidCall`, with the field of the call.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use bytes::Bytes;
use serde_json::Value;

use crate::catalog::InvalidCallCode;
use crate::refusal::CallField;
use crate::wire::shape::WireShape;

/// Why metadata does not have the shape of its operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShapeCause {
    /// The metadata text is not JSON.
    NotJson,
    /// A member that the shape requires is missing.
    MemberMissing,
    /// A member that the shape does not have.
    MemberUnknown,
    ExpectedObject,
    ExpectedArray,
    ExpectedText,
    ExpectedInteger,
    ExpectedBool,
    /// An integer outside the range that its type holds on the wire.
    IntegerOutsideWireRange,
    /// A text that is not the decimal form of an integer.
    DecimalTextMalformed,
    /// A text that is not a hyphenated lower-case UUID.
    UuidMalformed,
    /// A tag or a choice that no variant has.
    VariantUnknown,
    /// A slot that does not lie inside the value area.
    SlotOutsideValueArea,
    /// A slot that holds bytes that are not UTF-8 where the shape needs text.
    SlotNotUtf8,
    /// More members than the shape lists (a list or map above its count).
    CountAboveShape,
    /// No item in a list that holds at least one.
    CountBelowShape,
    /// The text of a lost call that no repeatable call wrote.
    LostCallUnreadable,
    /// A text that the type of the member does not accept (a code text of
    /// another form than the type holds).
    TextNotOfItsType,
}

impl ShapeCause {
    /// The words of the cause.
    pub const fn words(self) -> &'static str {
        match self {
            Self::NotJson => "the metadata is not JSON",
            Self::MemberMissing => "a required member is missing",
            Self::MemberUnknown => "the shape has no such member",
            Self::ExpectedObject => "an object is expected",
            Self::ExpectedArray => "an array is expected",
            Self::ExpectedText => "a text is expected",
            Self::ExpectedInteger => "an integer is expected",
            Self::ExpectedBool => "a boolean is expected",
            Self::IntegerOutsideWireRange => "the integer is outside the range of its wire type",
            Self::DecimalTextMalformed => "the text is not a decimal integer",
            Self::UuidMalformed => "the text is not a hyphenated lower-case UUID",
            Self::VariantUnknown => "no variant has this tag",
            Self::SlotOutsideValueArea => "the slot lies outside the value area",
            Self::SlotNotUtf8 => "the slot is not UTF-8 text",
            Self::CountAboveShape => "more items than the shape allows",
            Self::CountBelowShape => "the list holds no item",
            Self::LostCallUnreadable => "the text is no lost call that a repeat can run",
            Self::TextNotOfItsType => "the text is not a value of the type of the member",
        }
    }
}

/// A shape failure: the path of the member and the cause.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShapeRefused {
    pub path: String,
    pub cause: ShapeCause,
}

/// A value outside its v9 bound.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValueRefused {
    pub code: InvalidCallCode,
    /// The argument of the call. `None` until the record that holds the member
    /// names it.
    pub field: Option<CallField>,
    /// The index, from 0, of the list item that holds the value. `None` for a
    /// value outside a list, and for a refusal of the list itself.
    pub item: Option<usize>,
    pub detail: String,
}

/// Why a read failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReadFailure {
    /// A defect of the client library.
    Shape(ShapeRefused),
    /// A refusal of the call.
    Value(ValueRefused),
}

impl ReadFailure {
    /// The same failure with `field` for a value failure that names none.
    pub fn in_field(self, field: CallField) -> Self {
        match self {
            Self::Value(refused) => Self::Value(ValueRefused {
                field: refused.field.or(Some(field)),
                ..refused
            }),
            Self::Shape(shape) => Self::Shape(shape),
        }
    }

    /// The same failure with the index `item` of the list item that holds the
    /// refused value.
    pub fn in_item(self, item: usize) -> Self {
        match self {
            Self::Value(refused) => Self::Value(ValueRefused {
                item: Some(item),
                ..refused
            }),
            Self::Shape(shape) => Self::Shape(shape),
        }
    }
}

/// The value area of a call: the bytes that the slots of the metadata name.
#[derive(Debug, Clone, Copy)]
pub struct ValueArea<'a> {
    bytes: &'a [u8],
    /// The checked user values of a request that is read back in the process
    /// that wrote it. A call that came over a wire has none.
    kept: &'a [Bytes],
}

impl<'a> ValueArea<'a> {
    /// The area of `bytes`.
    pub const fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, kept: &[] }
    }

    /// The area of a request that this process wrote: `bytes`, and the
    /// checked user values `kept` ([`super::write::WireOut::into_kept`]).
    pub const fn of_kept(bytes: &'a [u8], kept: &'a [Bytes]) -> Self {
        Self { bytes, kept }
    }

    /// The bytes `offset..offset + length`, when they lie inside the area.
    pub fn slice(&self, offset: u64, length: u64) -> Option<&'a [u8]> {
        let end = offset.checked_add(length)?;
        let start = usize::try_from(offset).ok()?;
        let end = usize::try_from(end).ok()?;
        self.bytes.get(start..end)
    }
}

/// A position in the metadata of a call.
#[derive(Clone)]
pub struct Reader<'a> {
    value: &'a Value,
    path: String,
    area: ValueArea<'a>,
}

impl<'a> Reader<'a> {
    /// The reader of the member `args` of a call.
    pub fn root(value: &'a Value, area: ValueArea<'a>) -> Self {
        Self {
            value,
            path: "args".to_owned(),
            area,
        }
    }

    /// The path of this position.
    pub fn path(&self) -> &str {
        &self.path
    }

    /// The value area of the call.
    pub fn area(&self) -> ValueArea<'a> {
        self.area
    }

    /// A shape failure at this position.
    pub fn shape(&self, cause: ShapeCause) -> ReadFailure {
        ReadFailure::Shape(ShapeRefused {
            path: self.path.clone(),
            cause,
        })
    }

    /// A value refusal at this position. The field comes from the record that
    /// holds this member.
    pub fn refuse(&self, code: InvalidCallCode, detail: impl Into<String>) -> ReadFailure {
        ReadFailure::Value(ValueRefused {
            code,
            field: None,
            item: None,
            detail: format!("{}: {}", self.path, detail.into()),
        })
    }

    /// The failure of a required member `name` that is missing.
    pub fn member_missing(&self, name: &str) -> ReadFailure {
        self.child(self.value, &format!(".{name}"))
            .shape(ShapeCause::MemberMissing)
    }

    fn child(&self, value: &'a Value, step: &str) -> Reader<'a> {
        Reader {
            value,
            path: format!("{}{}", self.path, step),
            area: self.area,
        }
    }

    /// The JSON object of this position.
    pub fn object(&self) -> Result<&'a serde_json::Map<String, Value>, ReadFailure> {
        self.value
            .as_object()
            .ok_or_else(|| self.shape(ShapeCause::ExpectedObject))
    }

    /// Refuses a member of this object that is not in `known`.
    pub fn only_members(&self, known: &[&str]) -> Result<(), ReadFailure> {
        for key in self.object()?.keys() {
            if !known.contains(&key.as_str()) {
                return Err(self
                    .child(self.value, &format!(".{key}"))
                    .shape(ShapeCause::MemberUnknown));
            }
        }
        Ok(())
    }

    /// The member `name`, which may be missing or `null` (then `None`).
    pub fn optional_member(&self, name: &str) -> Result<Option<Reader<'a>>, ReadFailure> {
        match self.object()?.get(name) {
            None | Some(Value::Null) => Ok(None),
            Some(value) => Ok(Some(self.child(value, &format!(".{name}")))),
        }
    }

    /// The member `name`, which must be present.
    pub fn member(&self, name: &str) -> Result<Reader<'a>, ReadFailure> {
        match self.object()?.get(name) {
            Some(value) => Ok(self.child(value, &format!(".{name}"))),
            None => Err(self
                .child(self.value, &format!(".{name}"))
                .shape(ShapeCause::MemberMissing)),
        }
    }

    /// Whether this value is `null`.
    pub fn is_null(&self) -> bool {
        self.value.is_null()
    }

    /// The items of the JSON array of this position, each with its own path.
    pub fn items(&self) -> Result<Vec<Reader<'a>>, ReadFailure> {
        let array = self
            .value
            .as_array()
            .ok_or_else(|| self.shape(ShapeCause::ExpectedArray))?;
        Ok(array
            .iter()
            .enumerate()
            .map(|(index, value)| self.child(value, &format!("[{index}]")))
            .collect())
    }

    /// The entries of the JSON object of this position.
    pub fn entries(&self) -> Result<Vec<(&'a str, Reader<'a>)>, ReadFailure> {
        Ok(self
            .object()?
            .iter()
            .map(|(key, value)| (key.as_str(), self.child(value, &format!(".{key}"))))
            .collect())
    }

    /// The text of this position.
    pub fn text(&self) -> Result<&'a str, ReadFailure> {
        self.value
            .as_str()
            .ok_or_else(|| self.shape(ShapeCause::ExpectedText))
    }

    /// The boolean of this position.
    pub fn boolean(&self) -> Result<bool, ReadFailure> {
        self.value
            .as_bool()
            .ok_or_else(|| self.shape(ShapeCause::ExpectedBool))
    }

    /// The JSON integer of this position, inside the wire range.
    pub fn integer(&self) -> Result<i64, ReadFailure> {
        let number = self
            .value
            .as_i64()
            .ok_or_else(|| self.shape(ShapeCause::ExpectedInteger))?;
        match number.unsigned_abs() <= crate::wire::shape::JSON_INTEGER_MAXIMUM as u64 {
            true => Ok(number),
            false => Err(self.shape(ShapeCause::IntegerOutsideWireRange)),
        }
    }

    /// The JSON integer of this position, in the whole `i64` range. A length
    /// or an instant is read with it, so that a value above the wire range is
    /// a refusal of its bound and never a shape failure.
    pub fn wide_integer(&self) -> Result<i64, ReadFailure> {
        self.value
            .as_i64()
            .ok_or_else(|| self.shape(ShapeCause::ExpectedInteger))
    }

    /// The microseconds of a length at this position: a non-negative count of
    /// at most the wire maximum. A count above it is the refusal
    /// `DURATION_OUT_OF_RANGE`, never a shape failure; a negative count is
    /// handed back for the caller to refuse as its own rule says.
    pub fn length_micros(&self) -> Result<Result<u64, i64>, ReadFailure> {
        let micros = self.wide_integer()?;
        match u64::try_from(micros) {
            Ok(count) if count <= crate::wire::shape::JSON_INTEGER_MAXIMUM.unsigned_abs() => {
                Ok(Ok(count))
            }
            Ok(_) => Err(self.refuse(
                InvalidCallCode::DurationOutOfRange,
                format!(
                    "{micros} microseconds are above {}",
                    crate::wire::shape::JSON_INTEGER_MAXIMUM
                ),
            )),
            Err(_) => Ok(Err(micros)),
        }
    }

    /// The decimal text of an integer.
    pub fn decimal(&self) -> Result<i64, ReadFailure> {
        self.text()?
            .parse::<i64>()
            .map_err(|_| self.shape(ShapeCause::DecimalTextMalformed))
    }

    /// The raw JSON of this position as text, for a member that another type
    /// of the core reads with serde.
    pub fn document_text(&self) -> String {
        self.value.to_string()
    }

    /// The JSON value of this position.
    pub fn json(&self) -> &'a Value {
        self.value
    }

    /// The bytes that this slot names, at most `max_bytes` of them.
    ///
    /// Errors: a shape failure when the slot is not `{"offset","length"}` or
    /// lies outside the value area; a value failure
    /// (`ByteSizeOutOfRange`) when the bytes are above `max_bytes`.
    pub fn slot(&self, max_bytes: usize) -> Result<&'a [u8], ReadFailure> {
        self.slot_within(max_bytes, InvalidCallCode::ByteSizeOutOfRange)
    }

    /// The checked user value that the writer of this process kept for this
    /// position. `None` for a slot of the value area, and for every position
    /// of a call that came over a wire.
    pub fn kept_value(&self) -> Option<&'a Bytes> {
        let index = self.value.get("kept")?.as_u64()?;
        self.area.kept.get(usize::try_from(index).ok()?)
    }

    /// The bytes of a user value that this slot names, at most `max_bytes` of
    /// them.
    ///
    /// Errors: as [`Reader::slot`], with `VALUE_TOO_LARGE` for bytes above
    /// `max_bytes`: the code that a user value has at every bound.
    pub fn value_slot(&self, max_bytes: usize) -> Result<&'a [u8], ReadFailure> {
        self.slot_within(max_bytes, InvalidCallCode::ValueTooLarge)
    }

    /// The raw bytes that this slot names in the value area, without a length
    /// check of its own.
    ///
    /// Errors: a shape failure when the slot is not `{"offset","length"}` or
    /// lies outside the value area.
    pub fn raw_slot(&self) -> Result<&'a [u8], ReadFailure> {
        self.only_members(&["offset", "length"])?;
        let offset = self.member("offset")?.index_number()?;
        let length = self.member("length")?.index_number()?;
        self.area
            .slice(offset, length)
            .ok_or_else(|| self.shape(ShapeCause::SlotOutsideValueArea))
    }

    fn slot_within(
        &self,
        max_bytes: usize,
        above: InvalidCallCode,
    ) -> Result<&'a [u8], ReadFailure> {
        let bytes = self.raw_slot()?;
        match bytes.len() > max_bytes {
            true => Err(self.refuse(
                above,
                format!("{} bytes are above the bound of {max_bytes}", bytes.len()),
            )),
            false => Ok(bytes),
        }
    }

    fn index_number(&self) -> Result<u64, ReadFailure> {
        self.value
            .as_u64()
            .ok_or_else(|| self.shape(ShapeCause::ExpectedInteger))
    }
}

/// A type that is read from call metadata. Each implementation states its
/// shape ([`WireShape`]) once, so the reader and the schema cannot differ.
pub trait ReadWire: WireShape + Sized {
    /// Reads a value of this type at `from`.
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure>;

    /// The value of a record member that is missing, when the type has one
    /// (the absent value of an optional member). `None`: the member is
    /// required.
    fn read_absent() -> Option<Self> {
        None
    }
}

/// Reads the member `name` of the record at `from` as `W`. A value refusal
/// that names no field gets `field`.
///
/// Errors: the failure of `W::read`; a shape failure when a required member is
/// missing.
pub fn read_member<W: ReadWire>(
    from: &Reader<'_>,
    name: &str,
    field: CallField,
) -> Result<W, ReadFailure> {
    let read = match from.optional_member(name)? {
        Some(member) => W::read(&member),
        None => W::read_absent().ok_or_else(|| from.member_missing(name)),
    };
    read.map_err(|failure| failure.in_field(field))
}

/// Reads the member `name` of the answer record at `from` as `W`. An answer
/// is written by the core, so a member that is missing, or outside its type,
/// is a shape failure of the relay, never a refusal of a call.
///
/// Errors: the failure of `W::read`; a shape failure when a required member
/// is missing.
pub fn read_answer_member<W: ReadWire>(from: &Reader<'_>, name: &str) -> Result<W, ReadFailure> {
    match from.optional_member(name)? {
        Some(member) => W::read(&member),
        None => W::read_absent().ok_or_else(|| from.member_missing(name)),
    }
}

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
