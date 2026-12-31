//! The forms of the event contract: what each value is on the wire, the traits that `#[derive(perennial_core_derive::EventSchema)]`
//! implements, the value types that implement them by hand, and the
//! refusals of the codec.
//!
//! Pure: no I/O.

use std::fmt;
use std::time::Duration;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::catalog::CodeCatalog;
use crate::core::bounded_values::BoundedText;
use crate::core::config::bounded::BoundedU32;
use crate::core::frame_values::ProcessId;

/// A JSON value of the wire form.
pub type WireValue = serde_json::Value;

/// The most characters of a name from the wire that a refusal quotes: an
/// event tag, a variant tag or a choice value that the contract does not
/// have. A longer name is cut.
pub const MAX_REFUSED_NAME_CHARS: usize = 64;

/// A name from the wire that the contract does not have, cut to
/// [`MAX_REFUSED_NAME_CHARS`].
pub type RefusedName = BoundedText<MAX_REFUSED_NAME_CHARS>;

/// What one value is on the wire.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ValueForm {
    /// A UUID. Wire: its hyphenated lower-case text.
    Uuid,
    /// Text of at most `max_chars` characters (Unicode scalar values).
    /// Wire: a JSON string.
    Text { max_chars: usize },
    /// A whole number from `min` to `max`. Wire: a JSON number.
    WholeNumber { min: i64, max: i64 },
    /// A duration. Wire: whole nanoseconds, from 0 to `u64::MAX`. A client
    /// whose duration type has microsecond resolution drops the
    /// nanoseconds below a microsecond.
    Duration,
    /// A point in time. Wire: whole nanoseconds since the Unix epoch, as an
    /// `i64`. A client whose time type has microsecond resolution drops the
    /// nanoseconds below a microsecond.
    Time,
    /// A member of one of the code catalogs of a [`CodeUnion`]. Wire: the
    /// member's value.
    Codes(&'static CodeUnion),
    /// A closed type of the contract ([`NamedType`]), by its name.
    Named(&'static str),
    /// A list of `item` values: at most `max_items` of them, and at most
    /// `max_wire_bytes` bytes of compact JSON for the whole list (brackets,
    /// commas and items). Wire: a JSON array.
    List {
        item: &'static ValueForm,
        max_items: usize,
        max_wire_bytes: usize,
    },
}

/// Several code catalogs whose members one value can be. The wire values
/// are unique across the catalogs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CodeUnion {
    /// The name of the union of the catalog types.
    pub alias_name: &'static str,
    pub doc: &'static str,
    pub catalogs: &'static [CodeCatalog],
}

/// Who reads a field.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FieldAccess {
    /// A field of the public contract.
    Public,
    /// A field that only the handler child reads. It is on the wire and on
    /// the class of the type, and it is not a field of the stable
    /// contract. A client keeps it out of the text form of the class.
    Internal,
}

/// One field of an event type or of a variant.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EventField {
    /// The field name; the attribute of a client has the same name.
    pub name: &'static str,
    /// The field doc, from the field's `///` lines.
    pub doc: &'static str,
    pub form: ValueForm,
    pub access: FieldAccess,
}

/// One event type. Wire form: `[name, field, ...]`, the fields in order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EventType {
    /// The wire tag and the type name: the Rust type name.
    pub name: &'static str,
    /// The type doc, from the type's `///` lines.
    pub doc: &'static str,
    /// The fields in wire order.
    pub fields: &'static [EventField],
}

/// A closed type that event fields hold.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NamedType {
    /// The Rust type name; the type of a client has the same name.
    pub name: &'static str,
    pub doc: &'static str,
    pub shape: NamedShape,
}

/// How a closed type is written.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NamedShape {
    /// An enum of unit variants. Wire: the value's text.
    Choice { values: &'static [ChoiceValue] },
    /// An enum whose variants are unit variants or have named fields. Wire:
    /// `[tag, field, ...]`. A client has one type per variant and a union
    /// of them.
    Variants { variants: &'static [VariantType] },
}

/// One value of a choice.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChoiceValue {
    /// The wire value: the variant name in SCREAMING_SNAKE_CASE.
    pub value: &'static str,
    pub doc: &'static str,
}

/// One variant of a variant type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VariantType {
    /// The wire tag: the Rust variant name.
    pub tag: &'static str,
    /// The type name of the variant: the type name, then the variant name.
    pub type_name: &'static str,
    pub doc: &'static str,
    /// The fields in wire order; none for a unit variant.
    pub fields: &'static [EventField],
}

/// A list of at most `MAX_ITEMS` values whose wire form has at most
/// `MAX_WIRE_BYTES` bytes. Only [`BoundedList::new`] builds one, so every
/// list has a wire form inside both bounds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BoundedList<T, const MAX_ITEMS: usize, const MAX_WIRE_BYTES: usize>(Vec<T>);

/// Why a list is not a [`BoundedList`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ListRefusal {
    #[error("the list has {items} items; the bound is {bound}")]
    OverItems { items: usize, bound: usize },
    #[error("the wire form of the list has {bytes} bytes; the bound is {bound}")]
    OverWireBytes { bytes: usize, bound: usize },
    #[error("an item of the list has no wire form: {0}")]
    ItemNotEncodable(#[from] EncodeRefusal),
}

impl<T: EventValue, const MAX_ITEMS: usize, const MAX_WIRE_BYTES: usize>
    BoundedList<T, MAX_ITEMS, MAX_WIRE_BYTES>
{
    /// The list of `items`. Pure.
    ///
    /// Errors: [`ListRefusal`] for more than `MAX_ITEMS` items, an item with
    /// no wire form, or a wire form over `MAX_WIRE_BYTES` bytes.
    pub fn new(items: Vec<T>) -> Result<Self, ListRefusal> {
        if items.len() > MAX_ITEMS {
            return Err(ListRefusal::OverItems {
                items: items.len(),
                bound: MAX_ITEMS,
            });
        }
        let bytes = wire_bytes_of_items(&items)?;
        match bytes <= MAX_WIRE_BYTES {
            true => Ok(Self(items)),
            false => Err(ListRefusal::OverWireBytes {
                bytes,
                bound: MAX_WIRE_BYTES,
            }),
        }
    }

    /// The items.
    pub fn items(&self) -> &[T] {
        &self.0
    }
}

/// Zero-allocation byte counter implementing [`std::io::Write`] for measuring
/// compact JSON wire byte length without constructing a `String`.
struct ByteCountWriter(usize);

impl std::io::Write for ByteCountWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0 = self.0.saturating_add(buf.len());
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn wire_value_byte_len(wire: &WireValue) -> usize {
    let mut counter = ByteCountWriter(0);
    let _written = serde_json::to_writer(&mut counter, wire);
    counter.0
}

fn json_str_wire_len(text: &str) -> usize {
    let mut len = 2usize; // opening and closing quotes
    for &byte in text.as_bytes() {
        len += match byte {
            b'"' | b'\\' | 0x08 | 0x0c | b'\n' | b'\r' | b'\t' => 2,
            0x00..=0x1f => 6,
            _ => 1,
        };
    }
    len
}

/// The bytes of the compact JSON of the array of the wire forms of `items`.
fn wire_bytes_of_items<T: EventValue>(items: &[T]) -> Result<usize, EncodeRefusal> {
    let mut bytes = 2usize; // '[' and ']'
    for (index, item) in items.iter().enumerate() {
        if index > 0 {
            bytes = bytes.saturating_add(1); // ','
        }
        bytes = bytes.saturating_add(item.wire_byte_len()?);
    }
    Ok(bytes)
}

impl<T: EventValue, const MAX_ITEMS: usize, const MAX_WIRE_BYTES: usize> EventValue
    for BoundedList<T, MAX_ITEMS, MAX_WIRE_BYTES>
{
    const FORM: ValueForm = ValueForm::List {
        item: &T::FORM,
        max_items: MAX_ITEMS,
        max_wire_bytes: MAX_WIRE_BYTES,
    };

    fn to_wire(&self) -> Result<WireValue, EncodeRefusal> {
        let wires = self
            .0
            .iter()
            .map(EventValue::to_wire)
            .collect::<Result<Vec<WireValue>, EncodeRefusal>>()?;
        Ok(WireValue::Array(wires))
    }

    fn wire_byte_len(&self) -> Result<usize, EncodeRefusal> {
        wire_bytes_of_items(&self.0)
    }

    fn from_wire(wire: &WireValue) -> Result<Self, DecodeRefusal> {
        let WireValue::Array(wires) = wire else {
            return Err(DecodeRefusal::wrong_kind(JsonKind::Array));
        };
        if wires.len() > MAX_ITEMS {
            return Err(DecodeRefusal::new(DecodeCause::ListOverItems {
                items: wires.len(),
                bound: MAX_ITEMS,
            }));
        }
        let bytes = wire_value_byte_len(wire);
        if bytes > MAX_WIRE_BYTES {
            return Err(DecodeRefusal::new(DecodeCause::ListOverWireBytes {
                bytes,
                bound: MAX_WIRE_BYTES,
            }));
        }
        wires
            .iter()
            .map(T::from_wire)
            .collect::<Result<Vec<T>, DecodeRefusal>>()
            .map(Self)
    }
}

/// A Rust type that an event field can have.
pub trait EventValue: Sized {
    /// The form of the value on the wire.
    const FORM: ValueForm;

    /// The wire form of the value.
    ///
    /// Errors: a duration or a time that its wire form cannot hold.
    fn to_wire(&self) -> Result<WireValue, EncodeRefusal>;

    /// The compact JSON byte length of [`Self::to_wire`]. Default counts bytes
    /// through a zero-alloc writer; leaf types override to avoid building a
    /// `WireValue` altogether.
    fn wire_byte_len(&self) -> Result<usize, EncodeRefusal> {
        Ok(wire_value_byte_len(&self.to_wire()?))
    }

    /// The value of a wire form.
    ///
    /// Errors: a JSON value of another kind, or a value outside the bound
    /// or the set of the type.
    fn from_wire(wire: &WireValue) -> Result<Self, DecodeRefusal>;
}

/// A closed type of the contract, recorded by the derive.
pub trait EventNamedValue: EventValue {
    const NAMED: NamedType;
}

/// An event type, recorded by the derive.
pub trait EventRecord: Sized {
    const TYPE: EventType;

    /// Push the wire form of each field, in order. The caller pushes the tag
    /// first.
    ///
    /// Errors: the first field that does not encode.
    fn fields_to_wire(&self, items: &mut Vec<WireValue>) -> Result<(), EncodeRefusal>;

    /// The event of the wire items after the tag.
    ///
    /// Errors: another number of items, or the first item that does not
    /// decode.
    fn from_wire_fields(fields: &[WireValue]) -> Result<Self, DecodeRefusal>;
}

/// The names from an event down to one value: field names, and the tag of
/// each variant on the way. Its length is bounded by the nesting of the
/// contract's types.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WirePath(Vec<&'static str>);

impl WirePath {
    /// The names, outermost first.
    pub fn names(&self) -> &[&'static str] {
        &self.0
    }
}

impl fmt::Display for WirePath {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0.is_empty() {
            true => formatter.write_str("the items of the event"),
            false => formatter.write_str(&self.0.join(".")),
        }
    }
}

/// The kind of JSON value that a form needs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JsonKind {
    Text,
    WholeNumber,
    Array,
}

impl fmt::Display for JsonKind {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let text = match self {
            Self::Text => "a JSON string",
            Self::WholeNumber => "a whole JSON number",
            Self::Array => "a JSON array",
        };
        formatter.write_str(text)
    }
}

/// Why a wire value does not decode.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum DecodeCause {
    #[error("expected {expected}")]
    WrongJsonKind { expected: JsonKind },
    #[error("expected {expected} items, found {found}")]
    ItemCount { expected: usize, found: usize },
    #[error("the number is outside {min}..={max}")]
    OutOfRange { min: i128, max: i128 },
    #[error("the text has {chars} characters; the bound is {bound}")]
    TextOverBound { chars: usize, bound: usize },
    #[error("the text is not a UUID in hyphenated lower-case form")]
    NotCanonicalUuid,
    #[error("the list has {items} items; the bound is {bound}")]
    ListOverItems { items: usize, bound: usize },
    #[error("the list has {bytes} bytes on the wire; the bound is {bound}")]
    ListOverWireBytes { bytes: usize, bound: usize },
    #[error("{type_name} has no value '{found}'")]
    UnknownName {
        type_name: &'static str,
        found: RefusedName,
    },
    #[error("a value of {type_name} is a JSON array whose first item is its variant's name")]
    NoVariantTag { type_name: &'static str },
}

/// A wire value that does not decode, and where it is.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{path}: {cause}")]
pub struct DecodeRefusal {
    pub path: WirePath,
    pub cause: DecodeCause,
}

impl DecodeRefusal {
    /// A refusal of the value itself.
    pub fn new(cause: DecodeCause) -> Self {
        Self {
            path: WirePath::default(),
            cause,
        }
    }

    /// The same refusal, inside the field or variant `name`.
    #[must_use]
    pub fn inside(mut self, name: &'static str) -> Self {
        self.path.0.insert(0, name);
        self
    }

    /// `found` items where the type has `expected`.
    pub fn item_count(expected: usize, found: usize) -> Self {
        Self::new(DecodeCause::ItemCount { expected, found })
    }

    /// `found` is not a value of `type_name`.
    pub fn unknown_name(type_name: &'static str, found: &str) -> Self {
        Self::new(DecodeCause::UnknownName {
            type_name,
            found: RefusedName::cut(found),
        })
    }

    fn wrong_kind(expected: JsonKind) -> Self {
        Self::new(DecodeCause::WrongJsonKind { expected })
    }

    fn out_of_range(min: i128, max: i128) -> Self {
        Self::new(DecodeCause::OutOfRange { min, max })
    }
}

/// Why a value has no wire form.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum EncodeCause {
    #[error("the duration has {nanos} ns; the wire holds at most u64::MAX ns")]
    DurationOverBound { nanos: u128 },
    #[error("the time {time} is outside the i64 nanoseconds of the wire")]
    TimeOutOfRange { time: DateTime<Utc> },
}

/// A value that has no wire form, and where it is.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{path}: {cause}")]
pub struct EncodeRefusal {
    pub path: WirePath,
    pub cause: EncodeCause,
}

impl EncodeRefusal {
    /// A refusal of the value itself.
    pub fn new(cause: EncodeCause) -> Self {
        Self {
            path: WirePath::default(),
            cause,
        }
    }

    /// The same refusal, inside the field or variant `name`.
    #[must_use]
    pub fn inside(mut self, name: &'static str) -> Self {
        self.path.0.insert(0, name);
        self
    }
}

/// The text of a JSON string.
///
/// Errors: `WrongJsonKind` for any other JSON value.
pub fn wire_text(wire: &WireValue) -> Result<&str, DecodeRefusal> {
    match wire {
        WireValue::String(text) => Ok(text.as_str()),
        WireValue::Null
        | WireValue::Bool(_)
        | WireValue::Number(_)
        | WireValue::Array(_)
        | WireValue::Object(_) => Err(DecodeRefusal::wrong_kind(JsonKind::Text)),
    }
}

/// The tag and the field items of a value of the variant type `type_name`.
///
/// Errors: `WrongJsonKind` for a value that is not an array;
/// `NoVariantTag` for an array whose first item is not a string.
pub fn wire_variant<'a>(
    wire: &'a WireValue,
    type_name: &'static str,
) -> Result<(&'a str, &'a [WireValue]), DecodeRefusal> {
    let WireValue::Array(items) = wire else {
        return Err(DecodeRefusal::wrong_kind(JsonKind::Array));
    };
    match items.split_first() {
        Some((WireValue::String(tag), fields)) => Ok((tag.as_str(), fields)),
        Some(_) | None => Err(DecodeRefusal::new(DecodeCause::NoVariantTag { type_name })),
    }
}

/// The value of a whole JSON number.
///
/// Errors: `WrongJsonKind` for any other JSON value, a fraction included.
pub(super) fn wire_whole_number(wire: &WireValue) -> Result<i128, DecodeRefusal> {
    let WireValue::Number(number) = wire else {
        return Err(DecodeRefusal::wrong_kind(JsonKind::WholeNumber));
    };
    match (number.as_i64(), number.as_u64()) {
        (Some(signed), _) => Ok(i128::from(signed)),
        (None, Some(unsigned)) => Ok(i128::from(unsigned)),
        (None, None) => Err(DecodeRefusal::wrong_kind(JsonKind::WholeNumber)),
    }
}

impl EventValue for Uuid {
    const FORM: ValueForm = ValueForm::Uuid;

    fn to_wire(&self) -> Result<WireValue, EncodeRefusal> {
        Ok(WireValue::String(self.hyphenated().to_string()))
    }

    fn wire_byte_len(&self) -> Result<usize, EncodeRefusal> {
        // Quoted hyphenated UUID is always 38 ASCII bytes.
        Ok(38)
    }

    fn from_wire(wire: &WireValue) -> Result<Self, DecodeRefusal> {
        let text = wire_text(wire)?;
        let mut stack = [0u8; 36];
        match Uuid::parse_str(text) {
            Ok(uuid) if uuid.hyphenated().encode_lower(&mut stack) == text => Ok(uuid),
            Ok(_) | Err(_) => Err(DecodeRefusal::new(DecodeCause::NotCanonicalUuid)),
        }
    }
}

impl<const MAX_CHARS: usize> EventValue for BoundedText<MAX_CHARS> {
    const FORM: ValueForm = ValueForm::Text {
        max_chars: MAX_CHARS,
    };

    fn to_wire(&self) -> Result<WireValue, EncodeRefusal> {
        Ok(WireValue::String(self.as_str().to_owned()))
    }

    fn wire_byte_len(&self) -> Result<usize, EncodeRefusal> {
        Ok(json_str_wire_len(self.as_str()))
    }

    fn from_wire(wire: &WireValue) -> Result<Self, DecodeRefusal> {
        let text = wire_text(wire)?;
        BoundedText::new(text.to_owned()).map_err(|over| {
            DecodeRefusal::new(DecodeCause::TextOverBound {
                chars: over.chars,
                bound: over.bound,
            })
        })
    }
}

impl<const MIN: u32, const MAX: u32> EventValue for BoundedU32<MIN, MAX> {
    const FORM: ValueForm = ValueForm::WholeNumber {
        min: MIN as i64,
        max: MAX as i64,
    };

    fn to_wire(&self) -> Result<WireValue, EncodeRefusal> {
        Ok(WireValue::from(self.get()))
    }

    fn from_wire(wire: &WireValue) -> Result<Self, DecodeRefusal> {
        let number = wire_whole_number(wire)?;
        u32::try_from(number)
            .ok()
            .and_then(|value| BoundedU32::try_from(value).ok())
            .ok_or_else(|| DecodeRefusal::out_of_range(i128::from(MIN), i128::from(MAX)))
    }
}

/// The largest process id: the largest `pid_t`, as [`ProcessId`] bounds it.
const MAX_PROCESS_ID: i64 = i32::MAX as i64;

impl EventValue for ProcessId {
    const FORM: ValueForm = ValueForm::WholeNumber {
        min: 1,
        max: MAX_PROCESS_ID,
    };

    fn to_wire(&self) -> Result<WireValue, EncodeRefusal> {
        Ok(WireValue::from(self.get()))
    }

    fn from_wire(wire: &WireValue) -> Result<Self, DecodeRefusal> {
        let number = wire_whole_number(wire)?;
        u32::try_from(number)
            .ok()
            .and_then(ProcessId::new)
            .ok_or_else(|| DecodeRefusal::out_of_range(1, i128::from(MAX_PROCESS_ID)))
    }
}

impl EventValue for Duration {
    const FORM: ValueForm = ValueForm::Duration;

    fn to_wire(&self) -> Result<WireValue, EncodeRefusal> {
        let nanos = self.as_nanos();
        match u64::try_from(nanos) {
            Ok(whole) => Ok(WireValue::from(whole)),
            Err(_over_u64) => Err(EncodeRefusal::new(EncodeCause::DurationOverBound { nanos })),
        }
    }

    fn from_wire(wire: &WireValue) -> Result<Self, DecodeRefusal> {
        let number = wire_whole_number(wire)?;
        match u64::try_from(number) {
            Ok(nanos) => Ok(Duration::from_nanos(nanos)),
            Err(_outside_u64) => Err(DecodeRefusal::out_of_range(0, i128::from(u64::MAX))),
        }
    }
}

impl EventValue for DateTime<Utc> {
    const FORM: ValueForm = ValueForm::Time;

    fn to_wire(&self) -> Result<WireValue, EncodeRefusal> {
        match self.timestamp_nanos_opt() {
            Some(nanos) => Ok(WireValue::from(nanos)),
            None => Err(EncodeRefusal::new(EncodeCause::TimeOutOfRange {
                time: *self,
            })),
        }
    }

    fn from_wire(wire: &WireValue) -> Result<Self, DecodeRefusal> {
        let number = wire_whole_number(wire)?;
        match i64::try_from(number) {
            Ok(nanos) => Ok(DateTime::<Utc>::from_timestamp_nanos(nanos)),
            Err(_outside_i64) => Err(DecodeRefusal::out_of_range(
                i128::from(i64::MIN),
                i128::from(i64::MAX),
            )),
        }
    }
}

#[cfg(test)]
mod schema_allocation_tests {
    use super::*;

    #[test]
    fn bounded_list_uuids_and_uuid_from_wire_allocate_zero_heap_blocks() {
        let uuids: Vec<Uuid> = (1u128..=100).map(Uuid::from_u128).collect();
        let before_list = crate::model_test_support::allocator::alloc_count_of_this_thread();
        let list = BoundedList::<Uuid, 100, 16_384>::new(uuids).expect("within bounds");
        let after_list = crate::model_test_support::allocator::alloc_count_of_this_thread();
        assert_eq!(
            after_list - before_list,
            0,
            "BoundedList::new(100 UUIDs) allocated {} heap blocks (expected 0)",
            after_list - before_list
        );
        // Verify exact wire byte length matches serialized JSON length.
        let wire = list.to_wire().expect("to_wire");
        assert_eq!(
            list.wire_byte_len().expect("wire_byte_len"),
            wire.to_string().len()
        );

        let sample_wire = WireValue::String(Uuid::from_u128(42).hyphenated().to_string());
        let before_uuid = crate::model_test_support::allocator::alloc_count_of_this_thread();
        let parsed = Uuid::from_wire(&sample_wire).expect("valid uuid");
        let after_uuid = crate::model_test_support::allocator::alloc_count_of_this_thread();
        assert_eq!(parsed, Uuid::from_u128(42));
        assert_eq!(
            after_uuid - before_uuid,
            0,
            "Uuid::from_wire allocated {} heap blocks (expected 0)",
            after_uuid - before_uuid
        );
    }
}
