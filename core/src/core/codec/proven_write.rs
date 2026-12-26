//! The writer that writes a value and proves its text in one pass.
//!
//! The text of a value that a program gives has to pass the strict read rule ([`super::check_json_text`]). The writer keeps
//! that rule while it writes, so its text needs no read: finite floats, at most [`MAX_JSON_DEPTH`] levels, no repeated
//! key, no integer above the digit bound. Its bytes are those of [`super::to_json_string`].
//!
//! It never judges a value. Where it cannot prove the rule, it gives up ([`GaveUp`]) and says nothing about the cause:
//! the caller writes the value with [`super::to_json_string`] and checks the text, and that path decides.

use std::collections::HashSet;
use std::fmt::Write as _;
use std::hash::{BuildHasherDefault, Hasher};

use serde::ser::{self, Serialize, Serializer};

use super::strict::{
    number_token_field, push_float, text_of_token, token_form, CheckedNumber, FloatText, TokenForm,
    NUMBER_TOKEN,
};
use super::strict_read::{text_shape, MAX_JSON_DEPTH};
use super::user_value::is_engine_key;

/// The struct name and the field name that `serde_json` writes as the raw text of one JSON value
/// (`serde_json::raw::TOKEN`).
pub(super) const RAW_VALUE_TOKEN: &str = "$serde_json::private::RawValue";

/// An object with more keys than this looks for a repeated key in a set; a smaller one compares the keys one by one.
/// Engine tuning: another number moves time between the two ways, and both find each repeated key.
const KEYS_COMPARED_ONE_BY_ONE: usize = 32;

/// The writer could not prove the text. It is no refusal: the value can still have a strict text.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the one-pass writer did not prove the text of the value")]
pub(super) struct GaveUp;

impl ser::Error for GaveUp {
    fn custom<T: std::fmt::Display>(_message: T) -> Self {
        Self
    }
}

/// A text that passes the strict read rule, and its depth. No object of it holds a key that only the engine writes.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct ProvenText {
    pub(super) text: String,
    /// The deepest nesting of arrays and objects, as in [`super::strict_read::TextShape`].
    pub(super) deepest: usize,
}

/// Writes `value` and proves its text.
///
/// Errors: [`GaveUp`] for a value that breaks the rule, that holds a key of the engine, or whose kind the writer does not
/// prove (a map key that is itself a number token). Pure apart from the `Serialize` of `value`.
pub(super) fn proven_text_of<T: Serialize + ?Sized>(value: &T) -> Result<ProvenText, GaveUp> {
    let mut writer = Writer::new();
    value.serialize(&mut writer)?;
    Ok(ProvenText {
        text: writer.text,
        deepest: writer.deepest,
    })
}

struct Writer {
    text: String,
    /// The arrays and objects that are open now.
    open_levels: usize,
    deepest: usize,
    /// The hashes of the keys of the open objects, the outermost object first.
    key_hashes: Vec<u64>,
}

impl Writer {
    fn new() -> Self {
        Self {
            text: String::with_capacity(128),
            open_levels: 0,
            deepest: 0,
            key_hashes: Vec::new(),
        }
    }

    /// Opens `levels` arrays and objects.
    fn open(&mut self, levels: usize) -> Result<(), GaveUp> {
        self.open_levels += levels;
        self.deepest = self.deepest.max(self.open_levels);
        match self.open_levels > MAX_JSON_DEPTH {
            true => Err(GaveUp),
            false => Ok(()),
        }
    }

    fn close(&mut self, levels: usize) {
        self.open_levels -= levels;
    }

    fn string(&mut self, value: &str) {
        self.text.push('"');
        push_escaped(&mut self.text, value);
        self.text.push('"');
    }

    fn integer(&mut self, value: impl itoa::Integer) {
        self.text.push_str(itoa::Buffer::new().format(value));
    }

    fn float(&mut self, value: impl FloatText) -> Result<(), GaveUp> {
        match value.is_finite_float() {
            true => {
                push_float(&mut self.text, value);
                Ok(())
            }
            false => Err(GaveUp),
        }
    }

    fn displayed(&mut self, value: &(impl std::fmt::Display + ?Sized)) -> Result<(), GaveUp> {
        self.text.push('"');
        write!(EscapedText(&mut self.text), "{value}").map_err(|_refused| GaveUp)?;
        self.text.push('"');
        Ok(())
    }

    /// Writes `{"variant":`, the start of the object around the content of an enum variant.
    fn open_variant(&mut self, variant: &str) -> Result<(), GaveUp> {
        self.open(1)?;
        self.text.push('{');
        self.string(variant);
        self.text.push(':');
        match is_engine_key(variant) {
            true => Err(GaveUp),
            false => Ok(()),
        }
    }

    fn close_variant(&mut self) {
        self.text.push('}');
        self.close(1);
    }

    /// Writes the raw text of one JSON value, after a read of that part under the strict rule.
    fn raw(&mut self, raw: &str) -> Result<(), GaveUp> {
        let shape = text_shape(raw).map_err(|_refused| GaveUp)?;
        let deepest = self.open_levels + shape.deepest;
        if shape.engine_key.is_some() || deepest > MAX_JSON_DEPTH {
            return Err(GaveUp);
        }
        self.deepest = self.deepest.max(deepest);
        self.text.push_str(raw);
        Ok(())
    }

    fn number_token(&mut self, token: &str, number: CheckedNumber) -> Result<(), GaveUp> {
        match number {
            CheckedNumber::Float(float) => self.float(float)?,
            CheckedNumber::Signed(signed) => self.integer(signed),
            CheckedNumber::Unsigned(unsigned) => self.integer(unsigned),
            CheckedNumber::Digits => self.text.push_str(token),
        }
        Ok(())
    }
}

/// Writes text into a JSON string that is open.
struct EscapedText<'text>(&'text mut String);

impl std::fmt::Write for EscapedText<'_> {
    fn write_str(&mut self, part: &str) -> std::fmt::Result {
        push_escaped(self.0, part);
        Ok(())
    }
}

/// Whether one of the eight bytes of `word` has an escape in a JSON string: `"`, `\` or a byte below 0x20.
fn holds_an_escaped_byte(word: u64) -> bool {
    const ONES: u64 = u64::MAX / 0xff;
    const HIGH_BITS: u64 = ONES << 7;
    let below = |bytes: u64, limit: u64| bytes.wrapping_sub(ONES * limit) & !bytes & HIGH_BITS;
    let quotes = below(word ^ (ONES * u64::from(b'"')), 1);
    let backslashes = below(word ^ (ONES * u64::from(b'\\')), 1);
    (quotes | backslashes | below(word, 0x20)) != 0
}

/// The number of bytes at the start of `text` that stand in a JSON string as they are.
fn plain_length(text: &[u8]) -> usize {
    let mut plain = 0;
    let (words, _rest) = text.as_chunks::<8>();
    for word in words {
        if holds_an_escaped_byte(u64::from_le_bytes(*word)) {
            break;
        }
        plain += word.len();
    }
    plain
        + text[plain..]
            .iter()
            .take_while(|byte| !matches!(byte, b'"' | b'\\' | 0..0x20))
            .count()
}

/// Appends `value` as the content of a JSON string, with the escapes that `serde_json` writes.
fn push_escaped(text: &mut String, value: &str) {
    let mut rest = value;
    loop {
        let (plain, escaped) = rest.split_at(plain_length(rest.as_bytes()));
        text.push_str(plain);
        let Some(&byte) = escaped.as_bytes().first() else {
            return;
        };
        match byte {
            b'"' => text.push_str("\\\""),
            b'\\' => text.push_str("\\\\"),
            0x08 => text.push_str("\\b"),
            0x09 => text.push_str("\\t"),
            0x0a => text.push_str("\\n"),
            0x0c => text.push_str("\\f"),
            0x0d => text.push_str("\\r"),
            control => {
                write!(text, "\\u{control:04x}").expect("a String takes each text");
            }
        }
        // An escaped byte is ASCII, so the text goes on at a character.
        rest = &escaped[1..];
    }
}

/// A hash of the written text of a key. Equal keys have equal hashes; the hash of two other keys is equal by chance only,
/// and then the writer gives up.
fn key_hash(key: &str) -> u64 {
    const MIX: u64 = 0x9e37_79b9_7f4a_7c15;
    let (words, rest) = key.as_bytes().as_chunks::<8>();
    let mut last = [0_u8; 8];
    last[..rest.len()].copy_from_slice(rest);
    let mut hash = u64::try_from(key.len())
        .unwrap_or(u64::MAX)
        .wrapping_mul(MIX);
    for word in words.iter().chain(std::iter::once(&last)) {
        hash = (hash ^ u64::from_le_bytes(*word)).wrapping_mul(MIX);
        hash ^= hash >> 32;
    }
    hash
}

/// A key hash is mixed already.
#[derive(Default)]
struct SameHash(u64);

impl Hasher for SameHash {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        for byte in bytes {
            self.0 = (self.0 << 8) | u64::from(*byte);
        }
    }

    fn write_u64(&mut self, hash: u64) {
        self.0 = hash;
    }
}

/// An object that is open, or an array that is open (it has no keys).
struct Container<'writer> {
    writer: &'writer mut Writer,
    is_empty: bool,
    /// Where the hashes of its keys start in `Writer::key_hashes`.
    first_key: usize,
    /// The hashes of its keys, when it has more than [`KEYS_COMPARED_ONE_BY_ONE`].
    many_keys: Option<HashSet<u64, BuildHasherDefault<SameHash>>>,
    end: ContainerEnd,
}

/// What closes a container.
#[derive(Clone, Copy)]
enum ContainerEnd {
    Array,
    Object,
    /// An array in the object of an enum variant.
    ArrayOfVariant,
    /// An object in the object of an enum variant.
    ObjectOfVariant,
}

impl<'writer> Container<'writer> {
    fn open(writer: &'writer mut Writer, end: ContainerEnd) -> Result<Self, GaveUp> {
        writer.open(1)?;
        writer.text.push(match end {
            ContainerEnd::Array | ContainerEnd::ArrayOfVariant => '[',
            ContainerEnd::Object | ContainerEnd::ObjectOfVariant => '{',
        });
        Ok(Self {
            first_key: writer.key_hashes.len(),
            writer,
            is_empty: true,
            many_keys: None,
            end,
        })
    }

    fn next(&mut self) {
        match self.is_empty {
            true => self.is_empty = false,
            false => self.writer.text.push(','),
        }
    }

    fn item<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), GaveUp> {
        self.next();
        value.serialize(&mut *self.writer)
    }

    fn key<K: Serialize + ?Sized>(&mut self, key: &K) -> Result<(), GaveUp> {
        self.next();
        self.writer.text.push('"');
        let start = self.writer.text.len();
        key.serialize(KeyWriter(&mut *self.writer))?;
        let written = &self.writer.text[start..];
        // No character of an engine key has an escape, so the written text tells.
        if is_engine_key(written) {
            return Err(GaveUp);
        }
        let hash = key_hash(written);
        self.writer.text.push_str("\":");
        self.note_key(hash)
    }

    /// Notes the key with the hash `hash`; gives up when the object can hold the key already.
    fn note_key(&mut self, hash: u64) -> Result<(), GaveUp> {
        let is_new = match &mut self.many_keys {
            Some(keys) => keys.insert(hash),
            None => {
                let keys = &self.writer.key_hashes[self.first_key..];
                let is_new = !keys.contains(&hash);
                if keys.len() == KEYS_COMPARED_ONE_BY_ONE {
                    let mut many: HashSet<u64, _> = keys.iter().copied().collect();
                    many.insert(hash);
                    self.many_keys = Some(many);
                } else {
                    self.writer.key_hashes.push(hash);
                }
                is_new
            }
        };
        match is_new {
            true => Ok(()),
            false => Err(GaveUp),
        }
    }

    fn close(self) {
        self.writer.key_hashes.truncate(self.first_key);
        self.writer.text.push_str(match self.end {
            ContainerEnd::Array => "]",
            ContainerEnd::Object => "}",
            ContainerEnd::ArrayOfVariant => "]}",
            ContainerEnd::ObjectOfVariant => "}}",
        });
        self.writer.close(match self.end {
            ContainerEnd::Array | ContainerEnd::Object => 1,
            ContainerEnd::ArrayOfVariant | ContainerEnd::ObjectOfVariant => 2,
        });
    }
}

macro_rules! array_items {
    ($($form:ident::$method:ident),+) => {$(
        impl ser::$form for Container<'_> {
            type Ok = ();
            type Error = GaveUp;

            fn $method<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), GaveUp> {
                self.item(value)
            }

            fn end(self) -> Result<(), GaveUp> {
                self.close();
                Ok(())
            }
        }
    )+};
}

array_items!(
    SerializeSeq::serialize_element,
    SerializeTuple::serialize_element,
    SerializeTupleStruct::serialize_field,
    SerializeTupleVariant::serialize_field
);

impl ser::SerializeMap for Container<'_> {
    type Ok = ();
    type Error = GaveUp;

    fn serialize_key<T: Serialize + ?Sized>(&mut self, key: &T) -> Result<(), GaveUp> {
        self.key(key)
    }

    fn serialize_value<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), GaveUp> {
        value.serialize(&mut *self.writer)
    }

    fn end(self) -> Result<(), GaveUp> {
        self.close();
        Ok(())
    }
}

impl ser::SerializeStructVariant for Container<'_> {
    type Ok = ();
    type Error = GaveUp;

    fn serialize_field<T: Serialize + ?Sized>(
        &mut self,
        key: &'static str,
        value: &T,
    ) -> Result<(), GaveUp> {
        self.key(key)?;
        value.serialize(&mut *self.writer)
    }

    fn end(self) -> Result<(), GaveUp> {
        self.close();
        Ok(())
    }
}

/// A struct: an object, or the token of a text that `serde_json` writes as it is.
enum Fields<'writer> {
    Object(Container<'writer>),
    NumberToken(&'writer mut Writer),
    RawToken(&'writer mut Writer),
}

impl ser::SerializeStruct for Fields<'_> {
    type Ok = ();
    type Error = GaveUp;

    fn serialize_field<T: Serialize + ?Sized>(
        &mut self,
        key: &'static str,
        value: &T,
    ) -> Result<(), GaveUp> {
        match self {
            Self::Object(object) => {
                object.key(key)?;
                value.serialize(&mut *object.writer)
            }
            Self::NumberToken(writer) => {
                let number = number_token_field::<GaveUp, T>(key, value)?;
                text_of_token(value, |token| writer.number_token(token, number)).ok_or(GaveUp)?
            }
            Self::RawToken(writer) => text_of_token(value, |raw| writer.raw(raw)).ok_or(GaveUp)?,
        }
    }

    fn end(self) -> Result<(), GaveUp> {
        if let Self::Object(object) = self {
            object.close();
        }
        Ok(())
    }
}

macro_rules! integers {
    ($($method:ident($ty:ty)),+) => {$(
        fn $method(self, value: $ty) -> Result<(), GaveUp> {
            self.integer(value);
            Ok(())
        }
    )+};
}

impl<'writer> Serializer for &'writer mut Writer {
    type Ok = ();
    type Error = GaveUp;
    type SerializeSeq = Container<'writer>;
    type SerializeTuple = Container<'writer>;
    type SerializeTupleStruct = Container<'writer>;
    type SerializeTupleVariant = Container<'writer>;
    type SerializeMap = Container<'writer>;
    type SerializeStruct = Fields<'writer>;
    type SerializeStructVariant = Container<'writer>;

    integers! {
        serialize_i8(i8), serialize_i16(i16), serialize_i32(i32), serialize_i64(i64), serialize_i128(i128),
        serialize_u8(u8), serialize_u16(u16), serialize_u32(u32), serialize_u64(u64), serialize_u128(u128)
    }

    fn serialize_bool(self, value: bool) -> Result<(), GaveUp> {
        self.text.push_str(match value {
            true => "true",
            false => "false",
        });
        Ok(())
    }

    fn serialize_f32(self, value: f32) -> Result<(), GaveUp> {
        self.float(value)
    }

    fn serialize_f64(self, value: f64) -> Result<(), GaveUp> {
        self.float(value)
    }

    fn serialize_char(self, value: char) -> Result<(), GaveUp> {
        self.string(value.encode_utf8(&mut [0; 4]));
        Ok(())
    }

    fn serialize_str(self, value: &str) -> Result<(), GaveUp> {
        self.string(value);
        Ok(())
    }

    fn serialize_bytes(self, value: &[u8]) -> Result<(), GaveUp> {
        self.collect_seq(value)
    }

    fn serialize_none(self) -> Result<(), GaveUp> {
        self.serialize_unit()
    }

    fn serialize_some<T: Serialize + ?Sized>(self, value: &T) -> Result<(), GaveUp> {
        value.serialize(self)
    }

    fn serialize_unit(self) -> Result<(), GaveUp> {
        self.text.push_str("null");
        Ok(())
    }

    fn serialize_unit_struct(self, _name: &'static str) -> Result<(), GaveUp> {
        self.serialize_unit()
    }

    fn serialize_unit_variant(
        self,
        _name: &'static str,
        _variant_index: u32,
        variant: &'static str,
    ) -> Result<(), GaveUp> {
        self.serialize_str(variant)
    }

    fn serialize_newtype_struct<T: Serialize + ?Sized>(
        self,
        _name: &'static str,
        value: &T,
    ) -> Result<(), GaveUp> {
        value.serialize(self)
    }

    fn serialize_newtype_variant<T: Serialize + ?Sized>(
        self,
        _name: &'static str,
        _variant_index: u32,
        variant: &'static str,
        value: &T,
    ) -> Result<(), GaveUp> {
        self.open_variant(variant)?;
        value.serialize(&mut *self)?;
        self.close_variant();
        Ok(())
    }

    fn serialize_seq(self, _len: Option<usize>) -> Result<Container<'writer>, GaveUp> {
        Container::open(self, ContainerEnd::Array)
    }

    fn serialize_tuple(self, _len: usize) -> Result<Container<'writer>, GaveUp> {
        Container::open(self, ContainerEnd::Array)
    }

    fn serialize_tuple_struct(
        self,
        _name: &'static str,
        _len: usize,
    ) -> Result<Container<'writer>, GaveUp> {
        Container::open(self, ContainerEnd::Array)
    }

    fn serialize_tuple_variant(
        self,
        _name: &'static str,
        _variant_index: u32,
        variant: &'static str,
        _len: usize,
    ) -> Result<Container<'writer>, GaveUp> {
        self.open_variant(variant)?;
        Container::open(self, ContainerEnd::ArrayOfVariant)
    }

    fn serialize_map(self, _len: Option<usize>) -> Result<Container<'writer>, GaveUp> {
        Container::open(self, ContainerEnd::Object)
    }

    fn serialize_struct(self, name: &'static str, _len: usize) -> Result<Fields<'writer>, GaveUp> {
        match name {
            RAW_VALUE_TOKEN => Ok(Fields::RawToken(self)),
            NUMBER_TOKEN if matches!(token_form(), TokenForm::Number) => {
                Ok(Fields::NumberToken(self))
            }
            _ => Container::open(self, ContainerEnd::Object).map(Fields::Object),
        }
    }

    fn serialize_struct_variant(
        self,
        _name: &'static str,
        _variant_index: u32,
        variant: &'static str,
        _len: usize,
    ) -> Result<Container<'writer>, GaveUp> {
        self.open_variant(variant)?;
        Container::open(self, ContainerEnd::ObjectOfVariant)
    }

    fn collect_str<T: std::fmt::Display + ?Sized>(self, value: &T) -> Result<(), GaveUp> {
        self.displayed(value)
    }
}

/// Writes the text of a map key into the string that is open: the kinds that `serde_json` takes as a key. It gives up on
/// every other kind.
struct KeyWriter<'writer>(&'writer mut Writer);

macro_rules! no_keys {
    ($($method:ident($($argument:ty),*) -> $ok:ty;)+) => {$(
        fn $method(self, $(_: $argument),*) -> Result<$ok, GaveUp> {
            Err(GaveUp)
        }
    )+};
}

macro_rules! integer_keys {
    ($($method:ident($ty:ty)),+) => {$(
        fn $method(self, value: $ty) -> Result<(), GaveUp> {
            self.0.integer(value);
            Ok(())
        }
    )+};
}

type NoCompound = ser::Impossible<(), GaveUp>;

impl Serializer for KeyWriter<'_> {
    type Ok = ();
    type Error = GaveUp;
    type SerializeSeq = NoCompound;
    type SerializeTuple = NoCompound;
    type SerializeTupleStruct = NoCompound;
    type SerializeTupleVariant = NoCompound;
    type SerializeMap = NoCompound;
    type SerializeStruct = NoCompound;
    type SerializeStructVariant = NoCompound;

    integer_keys! {
        serialize_i8(i8), serialize_i16(i16), serialize_i32(i32), serialize_i64(i64), serialize_i128(i128),
        serialize_u8(u8), serialize_u16(u16), serialize_u32(u32), serialize_u64(u64), serialize_u128(u128)
    }

    no_keys! {
        serialize_bytes(&[u8]) -> ();
        serialize_none() -> ();
        serialize_unit() -> ();
        serialize_unit_struct(&'static str) -> ();
        serialize_seq(Option<usize>) -> NoCompound;
        serialize_tuple(usize) -> NoCompound;
        serialize_tuple_struct(&'static str, usize) -> NoCompound;
        serialize_tuple_variant(&'static str, u32, &'static str, usize) -> NoCompound;
        serialize_map(Option<usize>) -> NoCompound;
        serialize_struct(&'static str, usize) -> NoCompound;
        serialize_struct_variant(&'static str, u32, &'static str, usize) -> NoCompound;
    }

    fn serialize_bool(self, value: bool) -> Result<(), GaveUp> {
        self.0.serialize_bool(value)
    }

    fn serialize_f32(self, value: f32) -> Result<(), GaveUp> {
        self.0.float(value)
    }

    fn serialize_f64(self, value: f64) -> Result<(), GaveUp> {
        self.0.float(value)
    }

    fn serialize_char(self, value: char) -> Result<(), GaveUp> {
        self.serialize_str(value.encode_utf8(&mut [0; 4]))
    }

    fn serialize_str(self, value: &str) -> Result<(), GaveUp> {
        push_escaped(&mut self.0.text, value);
        Ok(())
    }

    fn serialize_some<T: Serialize + ?Sized>(self, _value: &T) -> Result<(), GaveUp> {
        Err(GaveUp)
    }

    fn serialize_unit_variant(
        self,
        _name: &'static str,
        _variant_index: u32,
        variant: &'static str,
    ) -> Result<(), GaveUp> {
        self.serialize_str(variant)
    }

    fn serialize_newtype_struct<T: Serialize + ?Sized>(
        self,
        _name: &'static str,
        value: &T,
    ) -> Result<(), GaveUp> {
        value.serialize(self)
    }

    fn serialize_newtype_variant<T: Serialize + ?Sized>(
        self,
        _name: &'static str,
        _variant_index: u32,
        _variant: &'static str,
        _value: &T,
    ) -> Result<(), GaveUp> {
        Err(GaveUp)
    }

    fn collect_str<T: std::fmt::Display + ?Sized>(self, value: &T) -> Result<(), GaveUp> {
        write!(EscapedText(&mut self.0.text), "{value}").map_err(|_refused| GaveUp)
    }
}

#[cfg(test)]
#[path = "proven_write_tests.rs"]
mod tests;
