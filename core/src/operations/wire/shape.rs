//! The published shape of a wire value: what the generated host encoders and
//! decoders read, and what the metadata bound derives from.
//!
//! A shape is data with `'static` parts only, so it is a constant. Each Rust
//! type that crosses the wire states its shape once ([`WireShape`]); the
//! reader and the writer of the type and its schema entry cannot drift apart.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

/// The kind of a value slot, fixed for each field by the operation schema.
/// The slot bytes sit in the value area of the call, outside the metadata.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ValueSlot {
    /// A user value: plain JSON text from the host encoder. Checked by
    /// `check_user_value_text` (strict JSON, depth, reserved keys) and bounded
    /// by `STORED_VALUE_MAXIMUM`.
    UserJson,
    /// Raw bytes (an output chunk, a text that is not user data): bounded by
    /// the length of its field, never parsed as JSON.
    RawBytes,
}

/// How many bytes one byte of a text takes at worst in JSON text: a control
/// character is written as `\u00XX`.
pub const JSON_ESCAPE_BYTES_PER_TEXT_BYTE: usize = 6;

/// Whether a member of a record may be missing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Presence {
    /// The member is always written.
    Required,
    /// The member may be missing or `null`: the value is absent.
    Optional,
}

/// One member of a record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WireField {
    pub name: &'static str,
    pub ty: WireType,
    pub presence: Presence,
}

/// One variant of a tagged union: the tag text and the members that follow
/// the tag.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WireVariant {
    pub tag: &'static str,
    pub fields: &'static [WireField],
}

/// The type of a wire value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WireType {
    Bool,
    /// UTF-8 text of at most `max_bytes` bytes.
    Text {
        max_bytes: usize,
    },
    /// A JSON integer inside `min..=max`. Both bounds are inside
    /// `-(2^53 - 1)..=2^53 - 1`.
    Integer {
        min: i64,
        max: i64,
    },
    /// An integer that can pass `2^53 - 1`: decimal text of an integer inside
    /// `min..=max`.
    DecimalText {
        min: i64,
        max: i64,
    },
    /// A UUID: hyphenated lower-case text of 36 bytes.
    Uuid,
    /// An instant: whole microseconds since the Unix epoch, a JSON integer.
    EpochMicros,
    /// A length of time: whole microseconds, a JSON integer inside
    /// `min..=max`. A wait or a window that must be above zero states
    /// `min: 1`.
    Micros {
        min: i64,
        max: i64,
    },
    /// A value slot: `{"offset": n, "length": m}` into the value area.
    Slot {
        kind: ValueSlot,
        max_bytes: usize,
    },
    /// A list of at most `max_items` items.
    List {
        item: &'static WireType,
        max_items: usize,
    },
    /// A map from text keys to values of one type.
    Map {
        key_max_bytes: usize,
        value: &'static WireType,
        max_entries: usize,
    },
    /// A value or `null`.
    Optional(&'static WireType),
    /// A record with named members.
    Record(&'static [WireField]),
    /// One text of a closed set.
    Choice(&'static [&'static str]),
    /// A record whose first member (`tag`) names the variant, with the members
    /// of that variant after it.
    Tagged {
        tag: &'static str,
        variants: &'static [WireVariant],
    },
    /// A JSON document that another type of the core defines and reads with
    /// serde (for example a schedule pattern). Its text is at most
    /// `max_bytes` bytes.
    Document {
        name: &'static str,
        max_bytes: usize,
    },
}

/// The widest JSON integer that fits `-(2^53 - 1)..=2^53 - 1`.
pub const JSON_INTEGER_MAXIMUM: i64 = (1 << 53) - 1;

/// Bytes of the longest JSON integer text.
const INTEGER_TEXT_BYTES: usize = 17;

impl WireType {
    /// The most bytes of the JSON text of a value of this type, with every text
    /// escaped at its worst. Pure.
    pub const fn max_json_bytes(&self) -> usize {
        match *self {
            Self::Bool => 5,
            Self::Text { max_bytes } => 2 + max_bytes * JSON_ESCAPE_BYTES_PER_TEXT_BYTE,
            Self::Integer { .. } | Self::EpochMicros | Self::Micros { .. } => INTEGER_TEXT_BYTES,
            Self::DecimalText { .. } => 2 + 20,
            Self::Uuid => 2 + 36,
            // {"offset":4294967295,"length":4294967295}
            Self::Slot { .. } => 41,
            Self::List { item, max_items } => 2 + max_items * (item.max_json_bytes() + 1),
            Self::Map {
                key_max_bytes,
                value,
                max_entries,
            } => {
                2 + max_entries
                    * (2 + key_max_bytes * JSON_ESCAPE_BYTES_PER_TEXT_BYTE
                        + 1
                        + value.max_json_bytes()
                        + 1)
            }
            Self::Optional(inner) => {
                let inner = inner.max_json_bytes();
                if inner > 4 {
                    inner
                } else {
                    4
                }
            }
            Self::Record(fields) => fields_json_bytes(fields, 0),
            Self::Choice(texts) => 2 + longest(texts) * JSON_ESCAPE_BYTES_PER_TEXT_BYTE,
            Self::Tagged { tag, variants } => {
                let mut widest = 0;
                let mut index = 0;
                while index < variants.len() {
                    let variant = &variants[index];
                    let size = fields_json_bytes(
                        variant.fields,
                        member_bytes(
                            tag.len(),
                            2 + variant.tag.len() * JSON_ESCAPE_BYTES_PER_TEXT_BYTE,
                        ),
                    );
                    if size > widest {
                        widest = size;
                    }
                    index += 1;
                }
                widest
            }
            Self::Document { max_bytes, .. } => max_bytes,
        }
    }
}

/// The bytes of one member: the quoted name, the colon, the value and the comma.
const fn member_bytes(name_len: usize, value_bytes: usize) -> usize {
    2 + name_len * JSON_ESCAPE_BYTES_PER_TEXT_BYTE + 1 + value_bytes + 1
}

/// The bytes of the record of `fields`, with `extra` bytes of members before them.
const fn fields_json_bytes(fields: &[WireField], extra: usize) -> usize {
    let mut total = 2 + extra;
    let mut index = 0;
    while index < fields.len() {
        let field = &fields[index];
        total += member_bytes(field.name.len(), field.ty.max_json_bytes());
        index += 1;
    }
    total
}

const fn longest(texts: &[&str]) -> usize {
    let mut longest = 0;
    let mut index = 0;
    while index < texts.len() {
        if texts[index].len() > longest {
            longest = texts[index].len();
        }
        index += 1;
    }
    longest
}

/// A Rust type that crosses the wire states its shape once.
pub trait WireShape {
    /// The shape of the type on the wire.
    const SHAPE: WireType;
    /// Whether a record member of this type may be missing.
    const PRESENCE: Presence = Presence::Required;
}
