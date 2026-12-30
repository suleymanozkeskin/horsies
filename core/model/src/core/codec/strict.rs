//! The one writer of the JSON text of a value.
//!
//! The text of a value has to pass the strict read rule ([`super::check_json_text`]). The writer keeps that rule while it
//! writes, so nobody reads its text again to check it: finite floats, no repeated key, no integer above the digit bound,
//! and the levels and the keys that the [`TextRule`] of the text allows. It also gives the shape of the text, which a later
//! judge of a user value needs ([`super::check_user_value_text`]).
//!
//! The text is compact, as `serde_json` writes it, with each float as Python's `json.dumps` writes it. Plain `serde_json`
//! writes a float that is not finite as `null`, which would change the value; here it is refused (Python's
//! `json.dumps(allow_nan=False)`).
//!
//! A value with several faults has the refusal of the first one in the order of the text.

use std::collections::HashSet;
use std::fmt::Write as _;
use std::hash::{BuildHasher, BuildHasherDefault, Hasher, RandomState};
use std::sync::OnceLock;

use serde::ser::{self, Error as _, Serialize, SerializeStruct, Serializer};

use super::json_text::JsonTextRefused;
use super::strict_read::{
    check_json_text_with, check_number_token, text_shape, EngineKeyFound, NumberKind,
    NumberTokenRefused, StrictJsonError, TextRule, TextShape,
};
use super::user_value::is_engine_key;

/// The struct name and the field name that `serde_json` writes as the raw text of one JSON value
/// (`serde_json::raw::TOKEN`).
pub(super) const RAW_VALUE_TOKEN: &str = "$serde_json::private::RawValue";

/// An object with more keys than this looks for a repeated key in a set; a smaller one compares the keys one by one.
/// Engine tuning: another number moves time between the two ways, and both find each repeated key.
const KEYS_COMPARED_ONE_BY_ONE: usize = 32;

/// What bounds the text of a value while it is written, and who hears of its progress.
#[derive(Debug, Clone, Copy)]
pub struct WriteBound {
    /// The most bytes of the text. The writer stops at the first item, key or text that passes it.
    pub limit: usize,
    /// The bytes between two calls of `counted`.
    pub count_every: usize,
    /// Hears how many bytes were written since its last call.
    pub counted: fn(usize),
}

/// Why a value does not become a text within a [`WriteBound`].
#[derive(Debug, thiserror::Error)]
pub enum BoundedTextRefused {
    /// The text is above the limit. The writer stopped there, so its size is not known.
    #[error("the JSON text of the value is above {limit} bytes")]
    AboveLimit { limit: usize },
    /// The value has no such text.
    #[error(transparent)]
    Refused(JsonTextRefused),
}

/// Why the writer stopped. On the heap, so that a result of the writer is one word.
#[derive(Debug)]
struct Refused(Box<BoundedTextRefused>);

impl Refused {
    fn not_strict(refused: StrictJsonError) -> Self {
        Self(Box::new(BoundedTextRefused::Refused(
            JsonTextRefused::NotStrictJson(refused),
        )))
    }

    fn above(limit: usize) -> Self {
        Self(Box::new(BoundedTextRefused::AboveLimit { limit }))
    }
}

impl std::fmt::Display for Refused {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(formatter)
    }
}

impl std::error::Error for Refused {}

impl ser::Error for Refused {
    fn custom<T: std::fmt::Display>(message: T) -> Self {
        Self(Box::new(BoundedTextRefused::Refused(
            JsonTextRefused::NotJsonNative(serde_json::Error::custom(message)),
        )))
    }
}

/// The text of `value` under `rule`, and its shape.
///
/// Errors: [`JsonTextRefused`] for the first fault of the value. Pure apart from the `Serialize` of `value`.
pub(super) fn strict_text_of<T: Serialize + ?Sized>(
    value: &T,
    rule: TextRule,
) -> Result<(String, TextShape), JsonTextRefused> {
    written_text_of(value, rule, None).map_err(|refused| match *refused.0 {
        BoundedTextRefused::Refused(refused) => refused,
        BoundedTextRefused::AboveLimit { .. } => unreachable!("a write with no bound has no limit"),
    })
}

/// The text of `value` under `rule` and within `bound`, and its shape.
///
/// Errors: [`BoundedTextRefused`]: above the limit, or the first fault of the value, whichever the text meets first.
/// Effects: the calls of `bound.counted`, and what the `Serialize` of `value` does.
pub(super) fn strict_text_within<T: Serialize + ?Sized>(
    value: &T,
    rule: TextRule,
    bound: WriteBound,
) -> Result<(String, TextShape), BoundedTextRefused> {
    written_text_of(value, rule, Some(bound)).map_err(|refused| *refused.0)
}

fn written_text_of<T: Serialize + ?Sized>(
    value: &T,
    rule: TextRule,
    bound: Option<WriteBound>,
) -> Result<(String, TextShape), Refused> {
    let mut writer = Writer::new(rule, bound);
    value.serialize(&mut writer)?;
    writer.look()?;
    let shape = TextShape {
        deepest: writer.deepest,
        engine_key: writer.engine_key,
    };
    Ok((writer.text, shape))
}

struct Writer {
    rule: TextRule,
    bound: Option<WriteBound>,
    /// The bytes that `WriteBound::counted` heard of.
    counted: usize,
    /// The length of the text from which on [`Writer::look`] has something to do.
    next_look: usize,
    text: String,
    /// The arrays and objects that are open now.
    open_levels: usize,
    deepest: usize,
    /// The first key that only the engine writes.
    engine_key: Option<EngineKeyFound>,
    /// The hashes of the keys of the open objects, the outermost object first.
    key_hashes: Vec<u64>,
}

impl Writer {
    fn new(rule: TextRule, bound: Option<WriteBound>) -> Self {
        Self {
            rule,
            bound,
            counted: 0,
            next_look: bound.map_or(usize::MAX, |bound| {
                bound.count_every.min(bound.limit.saturating_add(1))
            }),
            text: String::with_capacity(128),
            open_levels: 0,
            deepest: 0,
            engine_key: None,
            key_hashes: Vec::new(),
        }
    }

    /// Refuses a text above its limit, and tells the progress of the write when it is due.
    fn look(&mut self) -> Result<(), Refused> {
        let Some(bound) = self.bound else {
            return Ok(());
        };
        let length = self.text.len();
        if length > bound.limit {
            return Err(Refused::above(bound.limit));
        }
        if length - self.counted >= bound.count_every {
            (bound.counted)(length - self.counted);
            self.counted = length;
        }
        self.next_look =
            (self.counted.saturating_add(bound.count_every)).min(bound.limit.saturating_add(1));
        Ok(())
    }

    /// Refuses `more` bytes that pass the limit, before they are written.
    fn room_for(&self, more: usize) -> Result<(), Refused> {
        match self.bound {
            Some(bound) if self.text.len().saturating_add(more) > bound.limit => {
                Err(Refused::above(bound.limit))
            }
            Some(_) | None => Ok(()),
        }
    }

    /// Opens `levels` arrays and objects.
    fn open(&mut self, levels: usize) -> Result<(), Refused> {
        self.open_levels += levels;
        self.deepest = self.deepest.max(self.open_levels);
        match self.open_levels > self.rule.max_depth() {
            true => Err(too_deep(self.rule)),
            false => Ok(()),
        }
    }

    fn close(&mut self, levels: usize) {
        self.open_levels -= levels;
    }

    fn string(&mut self, value: &str) -> Result<(), Refused> {
        self.room_for(value.len())?;
        self.text.push('"');
        push_escaped(&mut self.text, value);
        self.text.push('"');
        Ok(())
    }

    fn integer(&mut self, value: impl itoa::Integer) {
        self.text.push_str(itoa::Buffer::new().format(value));
    }

    fn float(&mut self, value: impl FloatText) -> Result<(), Refused> {
        match value.is_finite_float() {
            true => {
                push_float(&mut self.text, value);
                Ok(())
            }
            false => Err(value.not_finite()),
        }
    }

    /// Judges the key that is written as `text[start..]`, after its quote: a key that only the engine writes is refused
    /// in a user value, and the first one is noted in a stored text.
    fn judge_key(&mut self, start: usize) -> Result<(), Refused> {
        // No character of an engine key has an escape, so the written text tells.
        let written = &self.text[start..];
        if !is_engine_key(written) {
            return Ok(());
        }
        match self.rule {
            TextRule::UserValue => Err(Refused::not_strict(StrictJsonError::EngineKey {
                offset: start - 1,
            })),
            TextRule::Stored => {
                if self.engine_key.is_none() {
                    let key = serde_json::from_str(&format!("\"{written}\""));
                    self.engine_key = Some(EngineKeyFound {
                        key: key.expect("a written key reads"),
                        deepest_before: self.deepest,
                    });
                }
                Ok(())
            }
        }
    }

    fn displayed(&mut self, value: &(impl std::fmt::Display + ?Sized)) -> Result<(), Refused> {
        self.text.push('"');
        write!(EscapedText(&mut self.text), "{value}").map_err(Refused::custom)?;
        self.text.push('"');
        Ok(())
    }

    /// Writes `{"variant":`, the start of the object around the content of an enum variant.
    fn open_variant(&mut self, variant: &str) -> Result<(), Refused> {
        self.open(1)?;
        self.text.push_str("{\"");
        let start = self.text.len();
        push_escaped(&mut self.text, variant);
        self.judge_key(start)?;
        self.text.push_str("\":");
        Ok(())
    }

    fn close_variant(&mut self) {
        self.text.push('}');
        self.close(1);
    }

    /// Writes the raw text of one JSON value, after a read of that part under the strict rule.
    fn raw(&mut self, raw: &str) -> Result<(), Refused> {
        self.room_for(raw.len())?;
        let shape = text_shape(raw)
            .map_err(|refused| Refused::not_strict(moved_by(refused, self.text.len())))?;
        let deepest = self.open_levels + shape.deepest;
        let engine_key = shape.engine_key.map(|found| EngineKeyFound {
            deepest_before: self.deepest.max(self.open_levels + found.deepest_before),
            ..found
        });
        match (self.rule, &engine_key) {
            (TextRule::UserValue, Some(found)) if found.deepest_before <= self.rule.max_depth() => {
                return Err(self.engine_key_in(raw));
            }
            (TextRule::Stored | TextRule::UserValue, _) if deepest > self.rule.max_depth() => {
                return Err(too_deep(self.rule));
            }
            (TextRule::Stored | TextRule::UserValue, _) => {}
        }
        self.deepest = self.deepest.max(deepest);
        self.engine_key = self.engine_key.take().or(engine_key);
        self.text.push_str(raw);
        Ok(())
    }

    /// The refusal of the first key of the raw text `raw` that only the engine writes, with its place in the whole text.
    #[cold]
    fn engine_key_in(&self, raw: &str) -> Refused {
        match check_json_text_with(raw, TextRule::UserValue) {
            Err(refused) => Refused::not_strict(moved_by(refused, self.text.len())),
            Ok(()) => unreachable!("the shape of the raw text names a key that the rule refuses"),
        }
    }

    fn number_token(&mut self, token: &str, number: CheckedNumber) -> Result<(), Refused> {
        match number {
            CheckedNumber::Float(float) => self.float(float)?,
            CheckedNumber::Signed(signed) => self.integer(signed),
            CheckedNumber::Unsigned(unsigned) => self.integer(unsigned),
            CheckedNumber::Digits => self.text.push_str(token),
        }
        Ok(())
    }
}

fn too_deep(rule: TextRule) -> Refused {
    Refused::not_strict(StrictJsonError::TooDeep {
        limit: rule.max_depth(),
    })
}

/// The refusal of a part of a text that starts at the byte `start`, for the whole text. Pure.
fn moved_by(refused: StrictJsonError, start: usize) -> StrictJsonError {
    use StrictJsonError as E;

    match refused {
        E::Empty | E::TooDeep { .. } => refused,
        E::NotUtf8 { offset } => E::NotUtf8 {
            offset: start + offset,
        },
        E::Syntax { offset, reason } => E::Syntax {
            offset: start + offset,
            reason,
        },
        E::NonStandardConstant { offset, constant } => E::NonStandardConstant {
            offset: start + offset,
            constant,
        },
        E::IntegerTooLong { offset } => E::IntegerTooLong {
            offset: start + offset,
        },
        E::NonFiniteFloat { offset } => E::NonFiniteFloat {
            offset: start + offset,
        },
        E::LoneSurrogate { offset } => E::LoneSurrogate {
            offset: start + offset,
        },
        E::EngineKey { offset } => E::EngineKey {
            offset: start + offset,
        },
        E::DuplicateKey { offset } => E::DuplicateKey {
            offset: start + offset,
        },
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
pub(super) fn push_escaped(text: &mut String, value: &str) {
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

/// The start value of the key hashes of this process. It is random, so an input whose keys have equal hashes is hard to
/// make.
fn hash_seed() -> u64 {
    static SEED: OnceLock<u64> = OnceLock::new();
    *SEED.get_or_init(|| RandomState::new().hash_one(0_u64))
}

/// A hash of the written text of a key. Equal keys have equal hashes. Two other keys have equal hashes by chance only, and
/// then a read of the object tells ([`Container::check_repeated`]).
fn key_hash(key: &str) -> u64 {
    const MIX: u64 = 0x9e37_79b9_7f4a_7c15;
    let (words, rest) = key.as_bytes().as_chunks::<8>();
    let mut last = [0_u8; 8];
    last[..rest.len()].copy_from_slice(rest);
    let mut hash = hash_seed()
        ^ u64::try_from(key.len())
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
    /// Where its text starts in `Writer::text`.
    start: usize,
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
    fn open(writer: &'writer mut Writer, end: ContainerEnd) -> Result<Self, Refused> {
        writer.open(1)?;
        let start = writer.text.len();
        writer.text.push(match end {
            ContainerEnd::Array | ContainerEnd::ArrayOfVariant => '[',
            ContainerEnd::Object | ContainerEnd::ObjectOfVariant => '{',
        });
        Ok(Self {
            first_key: writer.key_hashes.len(),
            writer,
            is_empty: true,
            start,
            many_keys: None,
            end,
        })
    }

    fn next(&mut self) -> Result<(), Refused> {
        match self.is_empty {
            true => self.is_empty = false,
            false => self.writer.text.push(','),
        }
        match self.writer.text.len() >= self.writer.next_look {
            true => self.writer.look(),
            false => Ok(()),
        }
    }

    fn item<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), Refused> {
        self.next()?;
        value.serialize(&mut *self.writer)
    }

    fn key<K: Serialize + ?Sized>(&mut self, key: &K) -> Result<(), Refused> {
        self.next()?;
        self.writer.text.push('"');
        let start = self.writer.text.len();
        key.serialize(KeyWriter(&mut *self.writer))?;
        self.writer.judge_key(start)?;
        let hash = key_hash(&self.writer.text[start..]);
        self.writer.text.push_str("\":");
        match self.is_new_key(hash) {
            true => Ok(()),
            false => self.check_repeated(),
        }
    }

    /// Notes the hash of a key. `false`: a key before it has the same hash.
    fn is_new_key(&mut self, hash: u64) -> bool {
        match &mut self.many_keys {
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
        }
    }

    /// Refuses the object, whose text ends with a key and its colon, when it holds that key two times. Reads the object:
    /// it runs only after two keys with equal hashes.
    #[cold]
    fn check_repeated(&self) -> Result<(), Refused> {
        let so_far = format!("{}null}}", &self.writer.text[self.start..]);
        match text_shape(&so_far) {
            Ok(_other_key_with_the_same_hash) => Ok(()),
            Err(repeated) => Err(Refused::not_strict(moved_by(repeated, self.start))),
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
            type Error = Refused;

            fn $method<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), Refused> {
                self.item(value)
            }

            fn end(self) -> Result<(), Refused> {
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
    type Error = Refused;

    fn serialize_key<T: Serialize + ?Sized>(&mut self, key: &T) -> Result<(), Refused> {
        self.key(key)
    }

    fn serialize_value<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), Refused> {
        value.serialize(&mut *self.writer)
    }

    fn end(self) -> Result<(), Refused> {
        self.close();
        Ok(())
    }
}

impl ser::SerializeStructVariant for Container<'_> {
    type Ok = ();
    type Error = Refused;

    fn serialize_field<T: Serialize + ?Sized>(
        &mut self,
        key: &'static str,
        value: &T,
    ) -> Result<(), Refused> {
        self.key(key)?;
        value.serialize(&mut *self.writer)
    }

    fn end(self) -> Result<(), Refused> {
        self.close();
        Ok(())
    }
}

/// A struct: an object, or the token of a text that `serde_json` writes as it is.
enum Fields<'writer> {
    Object(Container<'writer>),
    NumberToken(&'writer mut Writer, TokenField),
    RawToken(&'writer mut Writer),
}

/// Whether the one field of a number token is written.
#[derive(Clone, Copy, PartialEq, Eq)]
enum TokenField {
    Written,
    NotWritten,
}

impl SerializeStruct for Fields<'_> {
    type Ok = ();
    type Error = Refused;

    fn serialize_field<T: Serialize + ?Sized>(
        &mut self,
        key: &'static str,
        value: &T,
    ) -> Result<(), Refused> {
        match self {
            Self::Object(object) => {
                object.key(key)?;
                value.serialize(&mut *object.writer)
            }
            Self::NumberToken(_, TokenField::Written) => {
                Err(Refused::custom("a number token holds one field"))
            }
            Self::NumberToken(writer, field) => {
                *field = TokenField::Written;
                let number = number_token_field(key, value)?;
                text_of_token(value, |token| writer.number_token(token, number))
                    .ok_or_else(|| Refused::custom("a number token does not hold text"))?
            }
            Self::RawToken(writer) => text_of_token(value, |raw| writer.raw(raw))
                .ok_or_else(|| Refused::custom("expected RawValue"))?,
        }
    }

    fn end(self) -> Result<(), Refused> {
        match self {
            Self::Object(object) => object.close(),
            Self::NumberToken(_, TokenField::Written) | Self::RawToken(_) => {}
            Self::NumberToken(_, TokenField::NotWritten) => {
                return Err(Refused::custom(
                    "a number token holds the field it is named for",
                ));
            }
        }
        Ok(())
    }
}

macro_rules! integers {
    ($($method:ident($ty:ty)),+) => {$(
        fn $method(self, value: $ty) -> Result<(), Refused> {
            self.integer(value);
            Ok(())
        }
    )+};
}

impl<'writer> Serializer for &'writer mut Writer {
    type Ok = ();
    type Error = Refused;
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

    fn serialize_bool(self, value: bool) -> Result<(), Refused> {
        self.text.push_str(match value {
            true => "true",
            false => "false",
        });
        Ok(())
    }

    fn serialize_f32(self, value: f32) -> Result<(), Refused> {
        self.float(value)
    }

    fn serialize_f64(self, value: f64) -> Result<(), Refused> {
        self.float(value)
    }

    fn serialize_char(self, value: char) -> Result<(), Refused> {
        self.string(value.encode_utf8(&mut [0; 4]))
    }

    fn serialize_str(self, value: &str) -> Result<(), Refused> {
        self.string(value)
    }

    fn serialize_bytes(self, value: &[u8]) -> Result<(), Refused> {
        self.collect_seq(value)
    }

    fn serialize_none(self) -> Result<(), Refused> {
        self.serialize_unit()
    }

    fn serialize_some<T: Serialize + ?Sized>(self, value: &T) -> Result<(), Refused> {
        value.serialize(self)
    }

    fn serialize_unit(self) -> Result<(), Refused> {
        self.text.push_str("null");
        Ok(())
    }

    fn serialize_unit_struct(self, _name: &'static str) -> Result<(), Refused> {
        self.serialize_unit()
    }

    fn serialize_unit_variant(
        self,
        _name: &'static str,
        _variant_index: u32,
        variant: &'static str,
    ) -> Result<(), Refused> {
        self.serialize_str(variant)
    }

    fn serialize_newtype_struct<T: Serialize + ?Sized>(
        self,
        _name: &'static str,
        value: &T,
    ) -> Result<(), Refused> {
        value.serialize(self)
    }

    fn serialize_newtype_variant<T: Serialize + ?Sized>(
        self,
        _name: &'static str,
        _variant_index: u32,
        variant: &'static str,
        value: &T,
    ) -> Result<(), Refused> {
        self.open_variant(variant)?;
        value.serialize(&mut *self)?;
        self.close_variant();
        Ok(())
    }

    fn serialize_seq(self, _len: Option<usize>) -> Result<Container<'writer>, Refused> {
        Container::open(self, ContainerEnd::Array)
    }

    fn serialize_tuple(self, _len: usize) -> Result<Container<'writer>, Refused> {
        Container::open(self, ContainerEnd::Array)
    }

    fn serialize_tuple_struct(
        self,
        _name: &'static str,
        _len: usize,
    ) -> Result<Container<'writer>, Refused> {
        Container::open(self, ContainerEnd::Array)
    }

    fn serialize_tuple_variant(
        self,
        _name: &'static str,
        _variant_index: u32,
        variant: &'static str,
        _len: usize,
    ) -> Result<Container<'writer>, Refused> {
        self.open_variant(variant)?;
        Container::open(self, ContainerEnd::ArrayOfVariant)
    }

    fn serialize_map(self, _len: Option<usize>) -> Result<Container<'writer>, Refused> {
        Container::open(self, ContainerEnd::Object)
    }

    fn serialize_struct(self, name: &'static str, _len: usize) -> Result<Fields<'writer>, Refused> {
        match name {
            RAW_VALUE_TOKEN => Ok(Fields::RawToken(self)),
            NUMBER_TOKEN if matches!(token_form(), TokenForm::Number) => {
                Ok(Fields::NumberToken(self, TokenField::NotWritten))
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
    ) -> Result<Container<'writer>, Refused> {
        self.open_variant(variant)?;
        Container::open(self, ContainerEnd::ObjectOfVariant)
    }

    fn collect_str<T: std::fmt::Display + ?Sized>(self, value: &T) -> Result<(), Refused> {
        self.displayed(value)
    }
}

fn key_is_no_text() -> Refused {
    Refused::custom("key must be a string")
}

/// Writes the text of a map key into the string that is open: the kinds that `serde_json` takes as a key. It refuses every
/// other kind, with the words of `serde_json`.
struct KeyWriter<'writer>(&'writer mut Writer);

macro_rules! no_keys {
    ($($method:ident($($argument:ty),*) -> $ok:ty;)+) => {$(
        fn $method(self, $(_: $argument),*) -> Result<$ok, Refused> {
            Err(key_is_no_text())
        }
    )+};
}

macro_rules! integer_keys {
    ($($method:ident($ty:ty)),+) => {$(
        fn $method(self, value: $ty) -> Result<(), Refused> {
            self.0.integer(value);
            Ok(())
        }
    )+};
}

type NoCompound = ser::Impossible<(), Refused>;

impl Serializer for KeyWriter<'_> {
    type Ok = ();
    type Error = Refused;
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

    fn serialize_bool(self, value: bool) -> Result<(), Refused> {
        self.0.serialize_bool(value)
    }

    fn serialize_f32(self, value: f32) -> Result<(), Refused> {
        self.0.float(value)
    }

    fn serialize_f64(self, value: f64) -> Result<(), Refused> {
        self.0.float(value)
    }

    fn serialize_char(self, value: char) -> Result<(), Refused> {
        self.serialize_str(value.encode_utf8(&mut [0; 4]))
    }

    fn serialize_str(self, value: &str) -> Result<(), Refused> {
        push_escaped(&mut self.0.text, value);
        Ok(())
    }

    fn serialize_some<T: Serialize + ?Sized>(self, _value: &T) -> Result<(), Refused> {
        Err(key_is_no_text())
    }

    fn serialize_unit_variant(
        self,
        _name: &'static str,
        _variant_index: u32,
        variant: &'static str,
    ) -> Result<(), Refused> {
        self.serialize_str(variant)
    }

    fn serialize_newtype_struct<T: Serialize + ?Sized>(
        self,
        _name: &'static str,
        value: &T,
    ) -> Result<(), Refused> {
        value.serialize(self)
    }

    fn serialize_newtype_variant<T: Serialize + ?Sized>(
        self,
        _name: &'static str,
        _variant_index: u32,
        _variant: &'static str,
        _value: &T,
    ) -> Result<(), Refused> {
        Err(key_is_no_text())
    }

    fn collect_str<T: std::fmt::Display + ?Sized>(self, value: &T) -> Result<(), Refused> {
        write!(EscapedText(&mut self.0.text), "{value}").map_err(Refused::custom)
    }
}

/// A float that a stored text can hold: `f32` or `f64`.
trait FloatText: zmij::Float {
    fn is_finite_float(self) -> bool;

    /// Whether Python writes the float without an exponent ([`PYTHON_FIXED_EXPONENTS`]).
    fn is_written_fixed(self) -> bool;

    /// The refusal of a float that is not finite.
    fn not_finite(self) -> Refused;
}

macro_rules! float_text {
    ($($ty:ident),+) => {$(
        impl FloatText for $ty {
            fn is_finite_float(self) -> bool {
                self.is_finite()
            }

            fn is_written_fixed(self) -> bool {
                self == 0.0 || (1e-4..1e16).contains(&self.abs())
            }

            fn not_finite(self) -> Refused {
                Refused::custom(format!(
                    "non-finite {} float ({self}) is not valid JSON; RFC 8259 forbids NaN and Infinity",
                    stringify!($ty),
                ))
            }
        }
    )+};
}

float_text!(f32, f64);

/// The most digits of the shortest text of a float: 17 for an `f64`, 9 for an `f32`.
const MOST_FLOAT_DIGITS: usize = 17;

/// The decimal exponents that Python writes in fixed notation: `repr`
/// writes `d.ddd` times ten to an exponent from -4 to 15 without an
/// exponent (`Python/pystrtod.c`, `format_float_short`: `decpt` from -3 to
/// 16).
const PYTHON_FIXED_EXPONENTS: std::ops::RangeInclusive<i32> = -4..=15;

/// A float that is NaN or an infinity: it has no JSON text.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("a float that is not finite has no JSON text")]
pub struct FloatNotFinite;

/// The most bytes of the text of a stored float: a sign, 17 digits, a point, `e`, a sign and three digits of the exponent, as
/// in `-2.2250738585072014e-308`. A text without an exponent has at most 23 bytes: a sign, `0.000` and 17 digits.
pub const STORED_FLOAT_TEXT_MAXIMUM: usize = 24;

/// The text of `value` as every stored text writes a float, in `buffer`: the shortest digits that read back to it, in the
/// notation of Python's `repr`. It takes no heap.
///
/// Errors: [`FloatNotFinite`]. Pure apart from `buffer`.
pub fn format_stored_float(
    value: f64,
    buffer: &mut [u8; STORED_FLOAT_TEXT_MAXIMUM],
) -> Result<&str, FloatNotFinite> {
    if !value.is_finite() {
        return Err(FloatNotFinite);
    }
    let mut text = FloatBuffer {
        bytes: buffer,
        length: 0,
    };
    push_float(&mut text, value);
    let FloatBuffer { bytes, length } = text;
    Ok(std::str::from_utf8(&bytes[..length]).expect("the text of a float is ASCII"))
}

/// Takes the parts of the text of a float.
trait FloatTarget {
    fn push_part(&mut self, part: &str);
}

impl FloatTarget for String {
    fn push_part(&mut self, part: &str) {
        self.push_str(part);
    }
}

/// The text of one float on the stack: the first `length` of `bytes`.
struct FloatBuffer<'bytes> {
    bytes: &'bytes mut [u8; STORED_FLOAT_TEXT_MAXIMUM],
    length: usize,
}

impl FloatTarget for FloatBuffer<'_> {
    fn push_part(&mut self, part: &str) {
        let end = self.length + part.len();
        self.bytes[self.length..end].copy_from_slice(part.as_bytes());
        self.length = end;
    }
}

/// The zeros that a text without an exponent has beside its digits: at most 15, after the one digit of `1e15`.
const ZEROS: &str = "000000000000000";

/// Appends a finite float as Python's `repr` writes it. The shortest digits that read back to the float are the same in
/// both notations.
fn push_float(text: &mut impl FloatTarget, value: impl FloatText) {
    let mut buffer = zmij::Buffer::new();
    let float = buffer.format_finite(value);
    match value.is_written_fixed() && !float.contains('e') {
        true => text.push_part(float),
        false => push_in_python_notation(text, float),
    }
}

/// Appends the float with the text `float` (`-1.5e-7`, `1e16`, `0.00001`) in the notation of Python: an exponent in
/// [`PYTHON_FIXED_EXPONENTS`] in fixed notation, with `.0` after an integral value; any other one as `d.ddde±XX`, with a
/// sign and at least two exponent digits, and no `.` after a single digit.
fn push_in_python_notation(text: &mut impl FloatTarget, float: &str) {
    let unsigned = float.strip_prefix('-').unwrap_or(float);
    if unsigned.len() < float.len() {
        text.push_part("-");
    }
    let (mantissa, written_exponent) = unsigned.split_once('e').unwrap_or((unsigned, "0"));
    let (integer, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let written_digits = || integer.bytes().chain(fraction.bytes());
    let zeros_before = written_digits().take_while(|digit| *digit == b'0').count();
    let mut digits = [0_u8; MOST_FLOAT_DIGITS];
    let mut count = 0;
    let mut used = 0;
    for digit in written_digits().skip(zeros_before) {
        count += 1;
        if digit != b'0' {
            // The zeros between two digits are digits; the ones at the end are not.
            digits[used..count - 1].fill(b'0');
            digits[count - 1] = digit;
            used = count;
        }
    }
    let place = |count: usize| i32::try_from(count).expect("the text of a float is short");
    let exponent = place(integer.len()) - 1 - place(zeros_before)
        + written_exponent
            .parse::<i32>()
            .expect("the exponent of a float is a number");
    let digits = std::str::from_utf8(&digits[..used]).expect("digits are ASCII");
    match PYTHON_FIXED_EXPONENTS.contains(&exponent) {
        true => push_fixed(text, digits, exponent),
        false => push_scientific(text, digits, exponent),
    }
}

/// `digits` times ten to `exponent` (counted from the first digit) in fixed
/// notation, with at least one digit after the point.
fn push_fixed(text: &mut impl FloatTarget, digits: &str, exponent: i32) {
    match usize::try_from(exponent) {
        Ok(power) => {
            let integer_digits = power + 1;
            match digits.len() <= integer_digits {
                true => {
                    text.push_part(digits);
                    text.push_part(&ZEROS[..integer_digits - digits.len()]);
                    text.push_part(".0");
                }
                false => {
                    let (integer, fraction) = digits.split_at(integer_digits);
                    text.push_part(integer);
                    text.push_part(".");
                    text.push_part(fraction);
                }
            }
        }
        Err(_) => {
            // A negative exponent here is -4 to -1: 3 to 0 zeros after the point.
            let leading_zeros =
                usize::try_from(exponent.unsigned_abs() - 1).expect("a u32 fits a usize");
            text.push_part("0.");
            text.push_part(&ZEROS[..leading_zeros]);
            text.push_part(digits);
        }
    }
}

/// `digits` times ten to `exponent` as `d.ddde±XX`.
fn push_scientific(text: &mut impl FloatTarget, digits: &str, exponent: i32) {
    let (first, rest) = digits.split_at(1);
    text.push_part(first);
    if !rest.is_empty() {
        text.push_part(".");
        text.push_part(rest);
    }
    let magnitude = exponent.unsigned_abs();
    text.push_part(match (exponent < 0, magnitude < 10) {
        (true, true) => "e-0",
        (true, false) => "e-",
        (false, true) => "e+0",
        (false, false) => "e+",
    });
    text.push_part(itoa::Buffer::new().format(magnitude));
}

/// The name that `serde_json` gives the struct and the one field of a
/// `serde_json::Number` when `arbitrary_precision` is on in any crate of the
/// build graph (`serde_json::number::TOKEN`).
const NUMBER_TOKEN: &str = "$serde_json::private::Number";

/// What `serde_json` writes for a struct of the name [`NUMBER_TOKEN`] that
/// holds the text `1`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TokenForm {
    /// The number `1`: `serde_json` runs with `arbitrary_precision`, and the
    /// struct is the text of one number.
    Number,
    /// An object with one string field: `serde_json` runs without the
    /// feature, and the struct is an ordinary struct.
    Object,
}

/// A struct of the token name that holds the text `1`, for the probe of
/// [`token_form`].
struct TokenProbe;

impl Serialize for TokenProbe {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut token = serializer.serialize_struct(NUMBER_TOKEN, 1)?;
        token.serialize_field(NUMBER_TOKEN, "1")?;
        token.end()
    }
}

static TOKEN_FORM: OnceLock<TokenForm> = OnceLock::new();

/// How `serde_json` writes a struct of the token name in this process. Core
/// cannot see the `arbitrary_precision` flag of `serde_json` when it
/// compiles (another crate of the build graph may turn it on), so the first
/// call writes the probe through `serde_json` and keeps the answer. Writing
/// the probe to a `String` has no failure; one would be a defect of
/// `serde_json`, and ends the call loud.
fn token_form() -> TokenForm {
    *TOKEN_FORM.get_or_init(|| {
        let text = serde_json::to_string(&TokenProbe)
            .expect("serde_json writes a struct that holds the text 1");
        match text.as_str() {
            "1" => TokenForm::Number,
            _ => TokenForm::Object,
        }
    })
}

/// Whether a map that a serde_json deserializer gives is a number and not an
/// object, by its first key. With `arbitrary_precision` in the build,
/// serde_json gives a float, and an integer outside the `i64` and `u64` range,
/// as a map with the one key [`NUMBER_TOKEN`], whose value is the number's
/// text. Without it no map is a number. Each `Visitor` with a `visit_map`
/// that reads any JSON value asks this. Pure.
pub fn is_number_map(first_key: &str) -> bool {
    first_key == NUMBER_TOKEN && matches!(token_form(), TokenForm::Number)
}

/// A checked number token and how it is written.
#[derive(Debug, Clone, Copy)]
enum CheckedNumber {
    /// A float: written with `serialize_f64`.
    Float(f64),
    /// An integer that an `i64` holds (`-0` is `0`).
    Signed(i64),
    /// An integer above `i64::MAX` that a `u64` holds.
    Unsigned(u64),
    /// An integer that no 64-bit type holds: the token goes on with its
    /// digits.
    Digits,
}

/// Sort a number token that passed [`check_number_token`] by how it is
/// written. Pure.
fn checked_number(text: &str, kind: NumberKind) -> CheckedNumber {
    match kind {
        NumberKind::Float(float) => CheckedNumber::Float(float),
        NumberKind::Integer => match (text.parse::<i64>(), text.parse::<u64>()) {
            (Ok(signed), _) => CheckedNumber::Signed(signed),
            (Err(_), Ok(unsigned)) => CheckedNumber::Unsigned(unsigned),
            (Err(_), Err(_)) => CheckedNumber::Digits,
        },
    }
}

/// Check the one field of a number token: its name is [`NUMBER_TOKEN`] and
/// its value is the text of a number that a stored value may hold. Gives the
/// number, sorted by how it is written.
fn number_token_field<T: ?Sized + Serialize>(
    key: &str,
    value: &T,
) -> Result<CheckedNumber, Refused> {
    if key != NUMBER_TOKEN {
        return Err(Refused::custom(format!(
            "a number token holds the field {NUMBER_TOKEN}, not {key}"
        )));
    }
    let mut found: Option<CheckedNumber> = None;
    let mut rule = |text: &str| match check_number_token(text) {
        Ok(kind) => {
            found = Some(checked_number(text, kind));
            Ok(())
        }
        Err(refused) => Err(ProbeStop::NumberToken(refused)),
    };
    match value.serialize(TextProbe(&mut rule)) {
        Ok(()) => found.ok_or_else(|| Refused::custom("a number token does not hold text")),
        Err(ProbeStop::NumberToken(refused)) => {
            Err(Refused::custom(format!("a number is refused: {refused}")))
        }
        Err(ProbeStop::NotText) => Err(Refused::custom("a number token does not hold text")),
    }
}

/// Why the probe of a text stopped.
#[derive(Debug)]
enum ProbeStop {
    /// The text is not the text of a number that a stored value may hold.
    NumberToken(NumberTokenRefused),
    /// The value is not text (or the probe does not read its kind).
    NotText,
}

impl std::fmt::Display for ProbeStop {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NumberToken(refused) => std::fmt::Display::fmt(refused, formatter),
            Self::NotText => formatter.write_str("a value that is not text"),
        }
    }
}

impl std::error::Error for ProbeStop {}

impl ser::Error for ProbeStop {
    fn custom<T: std::fmt::Display>(_message: T) -> Self {
        Self::NotText
    }
}

/// A serializer that reads the text of a value and writes nothing: it gives
/// the text to its rule. A value that is not text is [`ProbeStop::NotText`].
struct TextProbe<'rule>(&'rule mut dyn FnMut(&str) -> Result<(), ProbeStop>);

/// Give the text of `value` to `take`. `None` for a value that is not text.
pub(super) fn text_of_token<T: ?Sized + Serialize, R>(
    value: &T,
    take: impl FnOnce(&str) -> R,
) -> Option<R> {
    let mut take = Some(take);
    let mut taken: Option<R> = None;
    let mut rule = |text: &str| {
        taken = take.take().map(|take| take(text));
        Ok(())
    };
    match value.serialize(TextProbe(&mut rule)) {
        Ok(()) => taken,
        Err(ProbeStop::NumberToken(_) | ProbeStop::NotText) => None,
    }
}

macro_rules! probe_not_text {
    ($($method:ident($argument:ty);)*) => {
        $(
            fn $method(self, _value: $argument) -> Result<(), ProbeStop> {
                Err(ProbeStop::NotText)
            }
        )*
    };
}

impl Serializer for TextProbe<'_> {
    type Ok = ();
    type Error = ProbeStop;
    type SerializeSeq = ser::Impossible<(), ProbeStop>;
    type SerializeTuple = ser::Impossible<(), ProbeStop>;
    type SerializeTupleStruct = ser::Impossible<(), ProbeStop>;
    type SerializeTupleVariant = ser::Impossible<(), ProbeStop>;
    type SerializeMap = ser::Impossible<(), ProbeStop>;
    type SerializeStruct = ser::Impossible<(), ProbeStop>;
    type SerializeStructVariant = ser::Impossible<(), ProbeStop>;

    probe_not_text! {
        serialize_bool(bool);
        serialize_i8(i8);
        serialize_i16(i16);
        serialize_i32(i32);
        serialize_i64(i64);
        serialize_i128(i128);
        serialize_u8(u8);
        serialize_u16(u16);
        serialize_u32(u32);
        serialize_u64(u64);
        serialize_u128(u128);
        serialize_f32(f32);
        serialize_f64(f64);
        serialize_char(char);
        serialize_bytes(&[u8]);
    }

    fn serialize_str(self, value: &str) -> Result<(), ProbeStop> {
        (self.0)(value)
    }

    fn collect_str<T: ?Sized + std::fmt::Display>(self, value: &T) -> Result<(), ProbeStop> {
        (self.0)(&value.to_string())
    }

    fn serialize_none(self) -> Result<(), ProbeStop> {
        Err(ProbeStop::NotText)
    }

    fn serialize_some<T: ?Sized + Serialize>(self, _value: &T) -> Result<(), ProbeStop> {
        Err(ProbeStop::NotText)
    }

    fn serialize_unit(self) -> Result<(), ProbeStop> {
        Err(ProbeStop::NotText)
    }

    fn serialize_unit_struct(self, _name: &'static str) -> Result<(), ProbeStop> {
        Err(ProbeStop::NotText)
    }

    fn serialize_unit_variant(
        self,
        _name: &'static str,
        _variant_index: u32,
        variant: &'static str,
    ) -> Result<(), ProbeStop> {
        (self.0)(variant)
    }

    fn serialize_newtype_struct<T: ?Sized + Serialize>(
        self,
        _name: &'static str,
        value: &T,
    ) -> Result<(), ProbeStop> {
        value.serialize(self)
    }

    fn serialize_newtype_variant<T: ?Sized + Serialize>(
        self,
        _name: &'static str,
        _variant_index: u32,
        _variant: &'static str,
        _value: &T,
    ) -> Result<(), ProbeStop> {
        Err(ProbeStop::NotText)
    }

    fn serialize_seq(self, _len: Option<usize>) -> Result<Self::SerializeSeq, ProbeStop> {
        Err(ProbeStop::NotText)
    }

    fn serialize_tuple(self, _len: usize) -> Result<Self::SerializeTuple, ProbeStop> {
        Err(ProbeStop::NotText)
    }

    fn serialize_tuple_struct(
        self,
        _name: &'static str,
        _len: usize,
    ) -> Result<Self::SerializeTupleStruct, ProbeStop> {
        Err(ProbeStop::NotText)
    }

    fn serialize_tuple_variant(
        self,
        _name: &'static str,
        _variant_index: u32,
        _variant: &'static str,
        _len: usize,
    ) -> Result<Self::SerializeTupleVariant, ProbeStop> {
        Err(ProbeStop::NotText)
    }

    fn serialize_map(self, _len: Option<usize>) -> Result<Self::SerializeMap, ProbeStop> {
        Err(ProbeStop::NotText)
    }

    fn serialize_struct(
        self,
        _name: &'static str,
        _len: usize,
    ) -> Result<Self::SerializeStruct, ProbeStop> {
        Err(ProbeStop::NotText)
    }

    fn serialize_struct_variant(
        self,
        _name: &'static str,
        _variant_index: u32,
        _variant: &'static str,
        _len: usize,
    ) -> Result<Self::SerializeStructVariant, ProbeStop> {
        Err(ProbeStop::NotText)
    }
}

#[cfg(any(test, feature = "test-support"))]
mod oracle;
#[cfg(test)]
mod tests;
