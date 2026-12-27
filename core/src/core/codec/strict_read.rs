//! The strict JSON read rule of the core (Python `core/codec/json_io.py`,
//! `loads_json` and `loads_json_bytes`).
//!
//! A text passes when Python's `loads_json` accepts it, with one decided
//! difference: an object that repeats a key is refused (Python's `json.loads`
//! keeps the last value). The rule:
//!
//! - RFC 8259 grammar, as Python's `json` module reads it: whitespace is
//!   space, tab, line feed and carriage return; a byte order mark is refused;
//!   one value, then only whitespace.
//! - No `NaN`, `Infinity` or `-Infinity`.
//! - An integer (no fraction, no exponent) has at most [`MAX_INT_DIGITS`]
//!   digits, Python's limit for integer text; it is kept exactly by readers.
//! - A number with a fraction or an exponent is a finite binary64 float:
//!   `1e400` is refused.
//! - A `\u` escape that leaves a lone UTF-16 surrogate is refused: UTF-8
//!   cannot store it.
//! - Nesting is at most [`MAX_JSON_DEPTH`] arrays and objects.
//! - An object repeats no key (keys compare after unescaping).
//! - Stored payloads are UTF-8 and not empty.
//!
//! A value text that user code built has two more rules ([`TextRule::UserValue`],
//! `super::user_value`): at most [`MAX_VALUE_JSON_DEPTH`] levels, and no key
//! that only the engine writes.
//!
//! The functions read the text and build no value. Error texts never name a
//! value of the text: the text is task input. Three refusals have the text of
//! Python's reader (`clients/python/horsies/core/codec/json_value.py:156, 180, 294`),
//! so the public messages that carry them are the same in both clients: a
//! non-standard constant, a number outside finite binary64 and a lone
//! surrogate. Python's text for them names no byte offset, so neither does
//! the core's; the variant keeps the offset. The other refusals name the byte
//! offset where the text breaks the rule.

use std::collections::HashSet;
use std::hash::{BuildHasherDefault, Hasher};
use std::ops::Range;

use super::user_value::{is_engine_key, MAX_VALUE_JSON_DEPTH};

/// Inline stack slots for object keys before spilling to a hash set + vector.
/// Keeps common small JSON objects (`<= 8` keys) completely heap-free.
const INLINE_OBJECT_KEYS: usize = 8;

/// Reference to an object key's unescaped UTF-8 text: either borrowed directly
/// from an in-memory [`SliceSource`] (0 copies, 0 allocs) or stored in
/// [`Reader::key_arena`].
#[derive(Clone, Copy)]
enum KeyRef {
    Source(usize, usize),
    Arena(usize, usize),
}

type SpilledKeyTable = (
    HashSet<u64, BuildHasherDefault<IdentityKeyHasher>>,
    Vec<KeyRef>,
);

#[derive(Default)]
struct IdentityKeyHasher(u64);

impl Hasher for IdentityKeyHasher {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            self.0 = (self.0 << 8) | u64::from(byte);
        }
    }

    fn write_u64(&mut self, hash: u64) {
        self.0 = hash;
    }
}

fn fnv1a_key_hash(bytes: &[u8]) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for &byte in bytes {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    hash
}

/// The deepest nesting of arrays and objects that the boundary accepts
/// (Python `MAX_JSON_DEPTH`).
pub const MAX_JSON_DEPTH: usize = 300;

/// The most digits of an integer (Python `sys.get_int_max_str_digits()`
/// default). The sign does not count.
pub const MAX_INT_DIGITS: usize = 4300;

/// Why a JSON text is refused.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum StrictJsonError {
    /// The text or payload is empty.
    #[error("JSON text is empty")]
    Empty,
    /// The payload is not UTF-8 from this byte on.
    #[error("JSON payload is not UTF-8 at byte {offset}")]
    NotUtf8 { offset: usize },
    /// The text breaks the JSON grammar at this byte.
    #[error("JSON parse failed at byte {offset}: {reason}")]
    Syntax { offset: usize, reason: SyntaxReason },
    /// `NaN`, `Infinity` or `-Infinity` at this byte. Python's text
    /// (`_reject_nonstandard_json_constant`).
    #[error("Non-standard JSON constant is not allowed: {constant}")]
    NonStandardConstant {
        offset: usize,
        constant: JsonConstant,
    },
    /// An integer with more than [`MAX_INT_DIGITS`] digits.
    #[error("JSON integer at byte {offset} has more than {MAX_INT_DIGITS} digits")]
    IntegerTooLong { offset: usize },
    /// A float that binary64 cannot hold as a finite value, starting at this
    /// byte. Python's text (`_parse_finite_float`).
    #[error("JSON number is outside the finite binary64 range")]
    NonFiniteFloat { offset: usize },
    /// A `\u` escape that leaves a lone UTF-16 surrogate, in the string that
    /// starts at this byte. Python's text (`_reject_lone_surrogate`).
    #[error("JSON string holds a lone surrogate")]
    LoneSurrogate { offset: usize },
    /// Arrays and objects nested deeper than the bound of the text kind:
    /// [`MAX_JSON_DEPTH`] for a stored text, [`MAX_VALUE_JSON_DEPTH`] for a
    /// user value.
    #[error("JSON text is nested deeper than {limit} levels")]
    TooDeep { limit: usize },
    /// A user value holds a key that only the engine writes; the key starts at
    /// this byte.
    #[error("JSON object holds a reserved engine key at byte {offset}")]
    EngineKey { offset: usize },
    /// An object repeats the key that starts at this byte.
    #[error("JSON object repeats the key at byte {offset}")]
    DuplicateKey { offset: usize },
}

/// A constant that Python's `json.loads` reads by default and the strict rule
/// refuses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JsonConstant {
    Nan,
    Infinity,
    NegativeInfinity,
}

impl JsonConstant {
    /// The constant as a JSON text writes it, which is the name that
    /// Python's `parse_constant` hook gets.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Nan => "NaN",
            Self::Infinity => "Infinity",
            Self::NegativeInfinity => "-Infinity",
        }
    }
}

impl std::fmt::Display for JsonConstant {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// The grammar rule that a refused text breaks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyntaxReason {
    UnexpectedEnd,
    UnexpectedCharacter,
    ControlCharacterInString,
    InvalidEscape,
    InvalidNumber,
    TrailingData,
}

impl std::fmt::Display for SyntaxReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let text = match self {
            Self::UnexpectedEnd => "the text ends inside a value",
            Self::UnexpectedCharacter => "a character that cannot start or continue a value",
            Self::ControlCharacterInString => "a control character inside a string",
            Self::InvalidEscape => "an invalid escape in a string",
            Self::InvalidNumber => "an invalid number",
            Self::TrailingData => "data after the value",
        };
        f.write_str(text)
    }
}

/// Which text the reader checks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TextRule {
    /// A stored text: at most [`MAX_JSON_DEPTH`] levels; any key.
    Stored,
    /// A value that user code built: at most [`MAX_VALUE_JSON_DEPTH`] levels;
    /// no key that only the engine writes.
    UserValue,
}

impl TextRule {
    /// The deepest nesting that the rule accepts.
    pub fn max_depth(self) -> usize {
        match self {
            Self::Stored => MAX_JSON_DEPTH,
            Self::UserValue => MAX_VALUE_JSON_DEPTH,
        }
    }
}

/// Check a stored payload: not empty, UTF-8, then [`check_json_text`].
pub fn check_json_bytes(payload: &[u8]) -> Result<(), StrictJsonError> {
    check_json_bytes_with(payload, TextRule::Stored)
}

/// Check a JSON text against the strict read rule (module docs). Does no
/// I/O and builds no value.
pub fn check_json_text(text: &str) -> Result<(), StrictJsonError> {
    check_json_text_with(text, TextRule::Stored)
}

/// Check a payload under `rule`: not empty, UTF-8, then [`check_json_text_with`].
pub fn check_json_bytes_with(payload: &[u8], rule: TextRule) -> Result<(), StrictJsonError> {
    if payload.is_empty() {
        return Err(StrictJsonError::Empty);
    }
    let text = std::str::from_utf8(payload).map_err(|error| StrictJsonError::NotUtf8 {
        offset: error.valid_up_to(),
    })?;
    check_json_text_with(text, rule)
}

/// Check a JSON text against the strict read rule and the depth and key rules
/// of `rule`. Does no I/O and builds no value.
pub fn check_json_text_with(text: &str, rule: TextRule) -> Result<(), StrictJsonError> {
    read_text(text, rule).map(|_shape| ())
}

/// The shape of a JSON text, for the rules of a user value
/// (`super::user_value::check_user_value_text`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TextShape {
    /// The deepest nesting of arrays and objects: the outermost one is level
    /// 1; a text with no array and no object is level 0.
    pub(crate) deepest: usize,
    /// The first key, in text order, that only the engine writes.
    pub(crate) engine_key: Option<EngineKeyFound>,
}

/// A key that only the engine writes, and where it stands beside the depth of its text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct EngineKeyFound {
    pub(crate) key: String,
    /// The deepest nesting before the key, with the object that holds it.
    pub(crate) deepest_before: usize,
}

/// The shape of a text that passes the strict read rule of a stored text.
///
/// Errors: the refusal of [`check_json_text`]. Pure.
pub(crate) fn text_shape(text: &str) -> Result<TextShape, StrictJsonError> {
    read_text(text, TextRule::Stored)
}

/// Read a text under `rule` and give its shape. Pure.
fn read_text(text: &str, rule: TextRule) -> Result<TextShape, StrictJsonError> {
    if text.is_empty() {
        return Err(StrictJsonError::Empty);
    }
    read_source(SliceSource::new(text), rule)
}

/// Read the text that `source` gives under `rule` and give its shape. The
/// text must not be empty. Pure apart from the reads of `source`.
fn read_source<S: ByteSource>(source: S, rule: TextRule) -> Result<TextShape, StrictJsonError> {
    let mut reader = Reader {
        source,
        rule,
        deepest: 0,
        engine_key: None,
        members: None,
        array_items: None,
        key_arena: Vec::new(),
    };
    reader.skip_whitespace();
    reader.value(0)?;
    reader.skip_whitespace();
    match reader.peek().is_none() {
        true => Ok(TextShape {
            deepest: reader.deepest,
            engine_key: reader.engine_key,
        }),
        false => Err(reader.syntax(SyntaxReason::TrailingData)),
    }
}

/// The member keys and value byte ranges of the top-level JSON object `text`
/// that passed the strict read rule. One reader checks the text and finds the
/// member text; no second JSON parser reads it. Pure.
pub(crate) fn stored_object_member_ranges(
    text: &str,
) -> Result<Vec<(String, Range<usize>)>, StrictJsonError> {
    if text.is_empty() {
        return Err(StrictJsonError::Empty);
    }
    let mut reader = Reader {
        source: SliceSource::new(text),
        rule: TextRule::Stored,
        deepest: 0,
        engine_key: None,
        members: Some(Vec::new()),
        array_items: None,
        key_arena: Vec::new(),
    };
    reader.skip_whitespace();
    if reader.peek() != Some(b'{') {
        return Err(reader.syntax(SyntaxReason::UnexpectedCharacter));
    }
    reader.value(0)?;
    reader.skip_whitespace();
    if reader.peek().is_some() {
        return Err(reader.syntax(SyntaxReason::TrailingData));
    }
    Ok(reader.members.unwrap_or_default())
}

/// The byte ranges of the items of the top-level JSON array `text` that
/// passed the strict read rule. One reader checks the text and finds the item
/// text. Pure.
pub(crate) fn stored_array_item_ranges(text: &str) -> Result<Vec<Range<usize>>, StrictJsonError> {
    if text.is_empty() {
        return Err(StrictJsonError::Empty);
    }
    let mut reader = Reader {
        source: SliceSource::new(text),
        rule: TextRule::Stored,
        deepest: 0,
        engine_key: None,
        members: None,
        array_items: Some(Vec::new()),
        key_arena: Vec::new(),
    };
    reader.skip_whitespace();
    if reader.peek() != Some(b'[') {
        return Err(reader.syntax(SyntaxReason::UnexpectedCharacter));
    }
    reader.value(0)?;
    reader.skip_whitespace();
    if reader.peek().is_some() {
        return Err(reader.syntax(SyntaxReason::TrailingData));
    }
    Ok(reader.array_items.unwrap_or_default())
}

/// Where a reader takes its bytes from: a text in memory, or a stream that
/// gives the bytes block by block. A source that cannot give a byte (the end,
/// or a failed read) shows the end of the text; the caller of the reader asks
/// the source why.
trait ByteSource {
    /// The byte `ahead` places after the position, or `None` when the text
    /// ends before it.
    fn peek_at(&mut self, ahead: usize) -> Option<u8>;
    /// Move the position forward by `count` bytes that `peek_at` showed.
    fn advance(&mut self, count: usize);
    /// The number of bytes before the position.
    fn position(&self) -> usize;
    /// Keep the bytes from the position on, until [`Self::unpin`].
    fn pin(&mut self);
    /// The bytes from the pin to the position.
    fn pinned_text(&self) -> &[u8];
    /// Drop the pin.
    fn unpin(&mut self);
    /// When the source backs a whole valid UTF-8 text in memory and the string
    /// starting at the current `"` contains no `\` escape or control byte,
    /// advances past the closing `"` and returns the content byte range.
    fn read_plain_string_range(&mut self) -> Option<Range<usize>> {
        None
    }
    /// Returns the valid UTF-8 slice for a range returned by
    /// [`Self::read_plain_string_range`].
    fn plain_str(&self, _range: Range<usize>) -> &str {
        ""
    }
}

impl<S: ByteSource + ?Sized> ByteSource for &mut S {
    fn peek_at(&mut self, ahead: usize) -> Option<u8> {
        (**self).peek_at(ahead)
    }

    fn advance(&mut self, count: usize) {
        (**self).advance(count);
    }

    fn position(&self) -> usize {
        (**self).position()
    }

    fn pin(&mut self) {
        (**self).pin();
    }

    fn pinned_text(&self) -> &[u8] {
        (**self).pinned_text()
    }

    fn unpin(&mut self) {
        (**self).unpin();
    }

    fn read_plain_string_range(&mut self) -> Option<Range<usize>> {
        (**self).read_plain_string_range()
    }

    fn plain_str(&self, range: Range<usize>) -> &str {
        (**self).plain_str(range)
    }
}

/// A text in memory.
struct SliceSource<'a> {
    text: &'a str,
    pos: usize,
    pinned: usize,
}

impl<'a> SliceSource<'a> {
    fn new(text: &'a str) -> Self {
        Self {
            text,
            pos: 0,
            pinned: 0,
        }
    }
}

impl ByteSource for SliceSource<'_> {
    fn peek_at(&mut self, ahead: usize) -> Option<u8> {
        self.text.as_bytes().get(self.pos + ahead).copied()
    }

    fn advance(&mut self, count: usize) {
        self.pos += count;
    }

    fn position(&self) -> usize {
        self.pos
    }

    fn pin(&mut self) {
        self.pinned = self.pos;
    }

    fn pinned_text(&self) -> &[u8] {
        &self.text.as_bytes()[self.pinned..self.pos]
    }

    fn unpin(&mut self) {}

    fn read_plain_string_range(&mut self) -> Option<Range<usize>> {
        let bytes = self.text.as_bytes();
        if bytes.get(self.pos) != Some(&b'"') {
            return None;
        }
        let start = self.pos + 1;
        let mut cursor = start;
        while let Some(&byte) = bytes.get(cursor) {
            match byte {
                b'"' => {
                    self.pos = cursor + 1;
                    return Some(start..cursor);
                }
                b'\\' | 0..0x20 => return None,
                _ => cursor += 1,
            }
        }
        None
    }

    fn plain_str(&self, range: Range<usize>) -> &str {
        &self.text[range]
    }
}

/// Where the read of a string puts its characters: an object key keeps its
/// unescaped text, for the comparison of the keys; a string value keeps
/// nothing, so the check of a large string holds no copy of it.
trait StringCharacters {
    /// One byte of the string as it is written (not a byte of an escape).
    fn written_byte(&mut self, byte: u8);
    /// The character that one escape names.
    fn escaped(&mut self, character: char);
}

/// The unescaped text of an object key, as UTF-8 bytes.
impl StringCharacters for Vec<u8> {
    fn written_byte(&mut self, byte: u8) {
        self.push(byte);
    }

    fn escaped(&mut self, character: char) {
        let mut buffer = [0u8; 4];
        self.extend_from_slice(character.encode_utf8(&mut buffer).as_bytes());
    }
}

/// The characters of a string value: checked, then not kept.
struct UnkeptCharacters;

impl StringCharacters for UnkeptCharacters {
    fn written_byte(&mut self, _byte: u8) {}

    fn escaped(&mut self, _character: char) {}
}

struct Reader<S: ByteSource> {
    source: S,
    rule: TextRule,
    /// The deepest level read so far.
    deepest: usize,
    /// The first key read so far that only the engine writes.
    engine_key: Option<EngineKeyFound>,
    /// When set, the keys and value byte ranges of the top-level object.
    members: Option<Vec<(String, Range<usize>)>>,
    /// When set, the byte ranges of the items of the top-level array.
    array_items: Option<Vec<Range<usize>>>,
    /// Shared scratch arena for escaped keys and streaming keys (0 heap allocs
    /// for in-memory unescaped JSON texts).
    key_arena: Vec<u8>,
}

fn key_str<'a, S: ByteSource>(source: &'a S, arena: &'a [u8], key: KeyRef) -> &'a str {
    match key {
        KeyRef::Source(start, end) => source.plain_str(start..end),
        KeyRef::Arena(start, end) => std::str::from_utf8(&arena[start..end])
            .expect("arena keys are validated as UTF-8 on insert"),
    }
}

impl<S: ByteSource> Reader<S> {
    fn peek(&mut self) -> Option<u8> {
        self.source.peek_at(0)
    }

    fn advance(&mut self, count: usize) {
        self.source.advance(count);
    }

    fn position(&self) -> usize {
        self.source.position()
    }

    fn syntax(&self, reason: SyntaxReason) -> StrictJsonError {
        StrictJsonError::Syntax {
            offset: self.position(),
            reason,
        }
    }

    fn non_standard_constant(&self, constant: JsonConstant) -> StrictJsonError {
        StrictJsonError::NonStandardConstant {
            offset: self.position(),
            constant,
        }
    }

    fn rest_starts_with(&mut self, literal: &[u8]) -> bool {
        literal
            .iter()
            .enumerate()
            .all(|(ahead, expected)| self.source.peek_at(ahead) == Some(*expected))
    }

    fn skip_whitespace(&mut self) {
        while let Some(b' ' | b'\t' | b'\n' | b'\r') = self.peek() {
            self.advance(1);
        }
    }

    /// One value. `depth` is the count of arrays and objects around it.
    fn value(&mut self, depth: usize) -> Result<(), StrictJsonError> {
        match self.peek() {
            None => Err(self.syntax(SyntaxReason::UnexpectedEnd)),
            Some(b'{') => self.object(depth + 1),
            Some(b'[') => self.array(depth + 1),
            Some(b'"') => self.string(&mut UnkeptCharacters),
            Some(b't') => self.literal(b"true"),
            Some(b'f') => self.literal(b"false"),
            Some(b'n') => self.literal(b"null"),
            Some(b'N') if self.rest_starts_with(b"NaN") => {
                Err(self.non_standard_constant(JsonConstant::Nan))
            }
            Some(b'I') if self.rest_starts_with(b"Infinity") => {
                Err(self.non_standard_constant(JsonConstant::Infinity))
            }
            Some(b'-') if self.rest_starts_with(b"-Infinity") => {
                Err(self.non_standard_constant(JsonConstant::NegativeInfinity))
            }
            Some(b'-' | b'0'..=b'9') => self.number(),
            Some(_) => Err(self.syntax(SyntaxReason::UnexpectedCharacter)),
        }
    }

    fn literal(&mut self, literal: &[u8]) -> Result<(), StrictJsonError> {
        match self.rest_starts_with(literal) {
            true => {
                self.advance(literal.len());
                Ok(())
            }
            false => Err(self.syntax(SyntaxReason::UnexpectedCharacter)),
        }
    }

    fn object(&mut self, depth: usize) -> Result<(), StrictJsonError> {
        if depth > self.rule.max_depth() {
            return Err(StrictJsonError::TooDeep {
                limit: self.rule.max_depth(),
            });
        }
        self.deepest = self.deepest.max(depth);
        self.advance(1); // '{'
        self.skip_whitespace();
        if self.peek() == Some(b'}') {
            self.advance(1);
            return Ok(());
        }
        let arena_mark = self.key_arena.len();
        let outcome = self.object_entries(depth);
        self.key_arena.truncate(arena_mark);
        outcome
    }

    fn object_entries(&mut self, depth: usize) -> Result<(), StrictJsonError> {
        let mut inline_keys = [KeyRef::Source(0, 0); INLINE_OBJECT_KEYS];
        let mut inline_len = 0_usize;
        let mut many_keys: Option<SpilledKeyTable> = None;
        loop {
            let key_offset = self.position();
            match self.peek() {
                Some(b'"') => {}
                None => return Err(self.syntax(SyntaxReason::UnexpectedEnd)),
                Some(_) => return Err(self.syntax(SyntaxReason::UnexpectedCharacter)),
            }
            let key_ref = self.key()?;
            let key_text = key_str(&self.source, &self.key_arena, key_ref);
            let recorded_key = match depth == 1 && self.members.is_some() {
                true => Some(key_text.to_owned()),
                false => None,
            };
            let engine_written = is_engine_key(key_text);
            if self.rule == TextRule::UserValue && engine_written {
                return Err(StrictJsonError::EngineKey { offset: key_offset });
            }
            if engine_written && self.engine_key.is_none() {
                self.engine_key = Some(EngineKeyFound {
                    key: key_text.to_owned(),
                    deepest_before: self.deepest,
                });
            }
            let is_duplicate = match &mut many_keys {
                None => {
                    let dup = inline_keys[..inline_len]
                        .iter()
                        .any(|&prev| key_str(&self.source, &self.key_arena, prev) == key_text);
                    if !dup {
                        if inline_len < INLINE_OBJECT_KEYS {
                            inline_keys[inline_len] = key_ref;
                            inline_len += 1;
                        } else {
                            let mut set = HashSet::with_capacity_and_hasher(
                                INLINE_OBJECT_KEYS * 2,
                                BuildHasherDefault::default(),
                            );
                            let mut refs = Vec::with_capacity(INLINE_OBJECT_KEYS * 2);
                            for &prev in &inline_keys {
                                set.insert(fnv1a_key_hash(
                                    key_str(&self.source, &self.key_arena, prev).as_bytes(),
                                ));
                                refs.push(prev);
                            }
                            set.insert(fnv1a_key_hash(key_text.as_bytes()));
                            refs.push(key_ref);
                            many_keys = Some((set, refs));
                        }
                    }
                    dup
                }
                Some((set, refs)) => {
                    let hash = fnv1a_key_hash(key_text.as_bytes());
                    if set.insert(hash) {
                        refs.push(key_ref);
                        false
                    } else if refs
                        .iter()
                        .any(|&prev| key_str(&self.source, &self.key_arena, prev) == key_text)
                    {
                        true
                    } else {
                        refs.push(key_ref);
                        false
                    }
                }
            };
            if is_duplicate {
                return Err(StrictJsonError::DuplicateKey { offset: key_offset });
            }
            self.skip_whitespace();
            match self.peek() {
                Some(b':') => self.advance(1),
                None => return Err(self.syntax(SyntaxReason::UnexpectedEnd)),
                Some(_) => return Err(self.syntax(SyntaxReason::UnexpectedCharacter)),
            }
            self.skip_whitespace();
            let value_start = self.position();
            self.value(depth)?;
            let value_end = self.position();
            if let (Some(key), Some(members)) = (recorded_key, self.members.as_mut()) {
                members.push((key, value_start..value_end));
            }
            self.skip_whitespace();
            match self.peek() {
                Some(b',') => {
                    self.advance(1);
                    self.skip_whitespace();
                }
                Some(b'}') => {
                    self.advance(1);
                    return Ok(());
                }
                None => return Err(self.syntax(SyntaxReason::UnexpectedEnd)),
                Some(_) => return Err(self.syntax(SyntaxReason::UnexpectedCharacter)),
            }
        }
    }

    fn array(&mut self, depth: usize) -> Result<(), StrictJsonError> {
        if depth > self.rule.max_depth() {
            return Err(StrictJsonError::TooDeep {
                limit: self.rule.max_depth(),
            });
        }
        self.deepest = self.deepest.max(depth);
        self.advance(1); // '['
        self.skip_whitespace();
        if self.peek() == Some(b']') {
            self.advance(1);
            return Ok(());
        }
        loop {
            let item_start = self.position();
            self.value(depth)?;
            let item_end = self.position();
            if depth == 1 {
                if let Some(items) = self.array_items.as_mut() {
                    items.push(item_start..item_end);
                }
            }
            self.skip_whitespace();
            match self.peek() {
                Some(b',') => {
                    self.advance(1);
                    self.skip_whitespace();
                }
                Some(b']') => {
                    self.advance(1);
                    return Ok(());
                }
                None => return Err(self.syntax(SyntaxReason::UnexpectedEnd)),
                Some(_) => return Err(self.syntax(SyntaxReason::UnexpectedCharacter)),
            }
        }
    }

    /// An object key at the current `"`; returns a reference to its unescaped
    /// UTF-8 text (borrowed directly from [`SliceSource`] when plain, or
    /// stored in [`Self::key_arena`]).
    fn key(&mut self) -> Result<KeyRef, StrictJsonError> {
        if let Some(range) = self.source.read_plain_string_range() {
            return Ok(KeyRef::Source(range.start, range.end));
        }
        let start = self.position();
        let arena_start = self.key_arena.len();
        let mut arena = std::mem::take(&mut self.key_arena);
        let result = self.string(&mut arena);
        let arena_end = arena.len();
        self.key_arena = arena;
        result?;
        // The escapes push whole characters, and the raw bytes are UTF-8
        // when the text is: a text that is not UTF-8 is refused as such
        // before this refusal is read.
        std::str::from_utf8(&self.key_arena[arena_start..arena_end]).map_err(|_| {
            StrictJsonError::Syntax {
                offset: start,
                reason: SyntaxReason::InvalidEscape,
            }
        })?;
        Ok(KeyRef::Arena(arena_start, arena_end))
    }

    /// A string at the current `"`. Each character goes to `characters`.
    fn string(&mut self, characters: &mut impl StringCharacters) -> Result<(), StrictJsonError> {
        let start = self.position();
        self.advance(1); // '"'
        loop {
            match self.peek() {
                None => return Err(self.syntax(SyntaxReason::UnexpectedEnd)),
                Some(b'"') => {
                    self.advance(1);
                    return Ok(());
                }
                Some(b'\\') => {
                    self.advance(1);
                    let character = self.escape(start)?;
                    characters.escaped(character);
                }
                Some(byte) if byte < 0x20 => {
                    return Err(self.syntax(SyntaxReason::ControlCharacterInString))
                }
                Some(byte) => {
                    characters.written_byte(byte);
                    self.advance(1);
                }
            }
        }
    }

    /// One escape after its `\`; returns the character it names.
    fn escape(&mut self, string_start: usize) -> Result<char, StrictJsonError> {
        let simple = match self.peek() {
            None => return Err(self.syntax(SyntaxReason::UnexpectedEnd)),
            Some(b'"') => Some('"'),
            Some(b'\\') => Some('\\'),
            Some(b'/') => Some('/'),
            Some(b'b') => Some('\u{8}'),
            Some(b'f') => Some('\u{c}'),
            Some(b'n') => Some('\n'),
            Some(b'r') => Some('\r'),
            Some(b't') => Some('\t'),
            Some(b'u') => None,
            Some(_) => return Err(self.syntax(SyntaxReason::InvalidEscape)),
        };
        self.advance(1);
        match simple {
            Some(character) => Ok(character),
            None => self.unicode_escape(string_start),
        }
    }

    /// The character of a `\uXXXX` escape (after the `u`), joining a
    /// surrogate pair. A surrogate without its pair is refused.
    fn unicode_escape(&mut self, string_start: usize) -> Result<char, StrictJsonError> {
        let lone = StrictJsonError::LoneSurrogate {
            offset: string_start,
        };
        let first = self.hex4()?;
        let code_point = match first {
            0xD800..=0xDBFF => {
                if !self.rest_starts_with(b"\\u") {
                    return Err(lone);
                }
                self.advance(2);
                let second = self.hex4()?;
                match second {
                    0xDC00..=0xDFFF => {
                        0x1_0000
                            + ((u32::from(first) - 0xD800) << 10)
                            + (u32::from(second) - 0xDC00)
                    }
                    _ => return Err(lone),
                }
            }
            0xDC00..=0xDFFF => return Err(lone),
            other => u32::from(other),
        };
        char::from_u32(code_point).ok_or(lone)
    }

    fn hex4(&mut self) -> Result<u16, StrictJsonError> {
        let mut value: u16 = 0;
        for ahead in 0..4 {
            let digit = self
                .source
                .peek_at(ahead)
                .and_then(|byte| char::from(byte).to_digit(16))
                .ok_or_else(|| self.syntax(SyntaxReason::InvalidEscape))?;
            // At most four hex digits: the value fits 16 bits.
            value = (value << 4) | u16::try_from(digit).unwrap_or(0);
        }
        self.advance(4);
        Ok(value)
    }

    fn digits(&mut self) -> usize {
        let start = self.position();
        while let Some(b'0'..=b'9') = self.peek() {
            self.advance(1);
        }
        self.position() - start
    }

    /// A number: `-? (0 | [1-9][0-9]*) (. [0-9]+)? ([eE] [+-]? [0-9]+)?`.
    fn number(&mut self) -> Result<(), StrictJsonError> {
        self.source.pin();
        let outcome = self.number_pinned();
        self.source.unpin();
        outcome
    }

    /// [`Self::number`], with the bytes of the number kept by the source
    /// from its first byte on.
    fn number_pinned(&mut self) -> Result<(), StrictJsonError> {
        let start = self.position();
        if self.peek() == Some(b'-') {
            self.advance(1);
        }
        let integer_digits = match self.peek() {
            Some(b'0') => {
                self.advance(1);
                1
            }
            Some(b'1'..=b'9') => self.digits(),
            None => return Err(self.syntax(SyntaxReason::UnexpectedEnd)),
            Some(_) => return Err(self.syntax(SyntaxReason::InvalidNumber)),
        };
        let mut is_float = false;
        if self.peek() == Some(b'.') && matches!(self.source.peek_at(1), Some(b'0'..=b'9')) {
            self.advance(1);
            let _fraction_digits = self.digits();
            is_float = true;
        }
        if let Some(b'e' | b'E') = self.peek() {
            // `1e` reads as `1` followed by data: the exponent counts only
            // when a digit follows its marker and its sign.
            let sign_length = match self.source.peek_at(1) {
                Some(b'+' | b'-') => 1,
                _ => 0,
            };
            if let Some(b'0'..=b'9') = self.source.peek_at(1 + sign_length) {
                self.advance(1 + sign_length);
                let _exponent_digits = self.digits();
                is_float = true;
            }
        }
        if !is_float {
            return match integer_digits > MAX_INT_DIGITS {
                true => Err(StrictJsonError::IntegerTooLong { offset: start }),
                false => Ok(()),
            };
        }
        let literal = std::str::from_utf8(self.source.pinned_text())
            .map_err(|_| self.syntax(SyntaxReason::InvalidNumber))?;
        match literal.parse::<f64>() {
            Ok(value) if value.is_finite() => Ok(()),
            Ok(_) => Err(StrictJsonError::NonFiniteFloat { offset: start }),
            Err(_) => Err(self.syntax(SyntaxReason::InvalidNumber)),
        }
    }
}

/// Why the text of one number token is refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub(super) enum NumberTokenRefused {
    /// An integer with more than [`MAX_INT_DIGITS`] digits.
    #[error("JSON integer has more than {MAX_INT_DIGITS} digits")]
    IntegerTooLong,
    /// A float that binary64 cannot hold as a finite value.
    #[error("JSON number is outside the finite binary64 range")]
    NonFiniteFloat,
    /// The text is not a number that binary64 reads.
    #[error("JSON number is not a number")]
    NotANumber,
}

/// What a number token that passed [`check_number_token`] is.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) enum NumberKind {
    /// No fraction and no exponent: the digits are exact.
    Integer,
    /// A fraction or an exponent: the finite binary64 that the text reads as.
    Float(f64),
}

/// The text of one number token split by the JSON grammar.
pub(super) struct NumberParts<'text> {
    pub(super) is_negative: bool,
    /// The integer digits, without the sign.
    pub(super) integer: &'text str,
    /// The digits after the decimal point.
    pub(super) fraction: Option<&'text str>,
    /// The digits of the exponent, with their sign when the text writes one.
    pub(super) exponent: Option<&'text str>,
}

impl NumberParts<'_> {
    /// Whether the token has a fraction or an exponent.
    fn is_float(&self) -> bool {
        self.fraction.is_some() || self.exponent.is_some()
    }
}

/// Split `literal` by `-? (0 | [1-9][0-9]*) (. [0-9]+)? ([eE] [+-]? [0-9]+)?`.
/// `None` for any text that is not a number of that grammar. Pure.
pub(super) fn split_number_grammar(literal: &str) -> Option<NumberParts<'_>> {
    let all_digits =
        |text: &str| !text.is_empty() && text.bytes().all(|byte| byte.is_ascii_digit());
    let unsigned = literal.strip_prefix('-').unwrap_or(literal);
    let (mantissa, exponent) = match unsigned.find(['e', 'E']) {
        Some(at) => (&unsigned[..at], Some(&unsigned[at + 1..])),
        None => (unsigned, None),
    };
    let (integer, fraction) = match mantissa.split_once('.') {
        Some((integer, fraction)) => (integer, Some(fraction)),
        None => (mantissa, None),
    };
    let integer_fits = integer == "0" || (all_digits(integer) && !integer.starts_with('0'));
    let fraction_fits = fraction.is_none_or(all_digits);
    let exponent_fits =
        exponent.is_none_or(|digits| all_digits(digits.strip_prefix(['+', '-']).unwrap_or(digits)));
    match integer_fits && fraction_fits && exponent_fits {
        true => Some(NumberParts {
            is_negative: literal.starts_with('-'),
            integer,
            fraction,
            exponent,
        }),
        false => None,
    }
}

/// The rules of a stored value for the text of one number token: the text
/// has the JSON number grammar, an integer (no fraction, no exponent) has at
/// most [`MAX_INT_DIGITS`] digits, and a float is finite as a binary64. The
/// reader of a text and the encode of a `serde_json::Number` (which
/// `arbitrary_precision` writes as its text) both call it, so that the rule
/// has one place. Gives the kind of the number, with the float of a float
/// token. Pure.
pub(super) fn check_number_token(literal: &str) -> Result<NumberKind, NumberTokenRefused> {
    let Some(parts) = split_number_grammar(literal) else {
        return Err(NumberTokenRefused::NotANumber);
    };
    match parts.is_float() {
        false if parts.integer.len() > MAX_INT_DIGITS => Err(NumberTokenRefused::IntegerTooLong),
        false => Ok(NumberKind::Integer),
        true => match literal.parse::<f64>() {
            Ok(value) if value.is_finite() => Ok(NumberKind::Float(value)),
            Ok(_) => Err(NumberTokenRefused::NonFiniteFloat),
            Err(_) => Err(NumberTokenRefused::NotANumber),
        },
    }
}

/// The most bytes that one read of a stream asks for.
const STREAM_READ_BYTES: usize = 64 * 1024;

/// Why a check over a reader gave no verdict, or refused the text.
#[derive(Debug, thiserror::Error)]
pub enum ReaderCheckError {
    /// The text breaks the strict read rule. The same refusal, with the same
    /// offset, as [`check_json_bytes_with`] gives for the same bytes.
    #[error(transparent)]
    Refused(#[from] StrictJsonError),
    /// The reader failed. The check read no further; no verdict was given.
    #[error("the read of the JSON text failed: {0}")]
    Read(std::io::Error),
}

/// Check the text that `reader` gives against the strict read rule and the
/// depth and key rules of `rule`: the answer of [`check_json_bytes_with`] on
/// the same bytes, with the same refusal and the same offset, and the text
/// never held whole in memory. The check holds one block of the text, the
/// bytes of the number being read, and the keys of the open objects.
///
/// `reader` is read to its end, also after a refusal, so that a text that is
/// not UTF-8 is refused as [`StrictJsonError::NotUtf8`] before any grammar
/// refusal, as the check of a payload does. A failed read ends the check.
///
/// Errors: [`ReaderCheckError::Refused`] with the refusal of the rule;
/// [`ReaderCheckError::Read`] with the failure of `reader`, in which case the
/// text is not known to pass or to fail.
pub fn check_json_reader_with<R: std::io::Read>(
    reader: R,
    rule: TextRule,
) -> Result<(), ReaderCheckError> {
    let mut source = StreamSource::new(reader);
    let outcome = read_source(&mut source, rule);
    source.read_to_end();
    if let Some(failure) = source.take_failure() {
        return Err(ReaderCheckError::Read(failure));
    }
    if source.is_empty() {
        return Err(StrictJsonError::Empty.into());
    }
    if let Some(offset) = source.not_utf8_at() {
        return Err(StrictJsonError::NotUtf8 { offset }.into());
    }
    outcome.map(|_shape| ()).map_err(ReaderCheckError::Refused)
}

/// The bytes of a stream, held one block at a time, with the check that
/// they are UTF-8.
struct StreamSource<R: std::io::Read> {
    reader: R,
    /// The held bytes: from `base` bytes after the start of the text.
    held: Vec<u8>,
    base: usize,
    /// The index in `held` of the position.
    cursor: usize,
    /// The index in `held` of the pin.
    pinned: Option<usize>,
    /// The bytes of `held` before this index are checked to be UTF-8.
    checked: usize,
    /// Where the text stops being UTF-8, once known.
    not_utf8_at: Option<usize>,
    /// The reader gave its end.
    ended: bool,
    failure: Option<std::io::Error>,
    /// The bytes that the reader gave so far.
    total: usize,
}

impl<R: std::io::Read> StreamSource<R> {
    fn new(reader: R) -> Self {
        Self {
            reader,
            held: Vec::new(),
            base: 0,
            cursor: 0,
            pinned: None,
            checked: 0,
            not_utf8_at: None,
            ended: false,
            failure: None,
            total: 0,
        }
    }

    /// Whether the reader gave no byte at all.
    fn is_empty(&self) -> bool {
        self.total == 0
    }

    fn take_failure(&mut self) -> Option<std::io::Error> {
        self.failure.take()
    }

    /// Where the bytes stop being UTF-8, when the reader was read to its end.
    fn not_utf8_at(&self) -> Option<usize> {
        self.not_utf8_at
    }

    /// Read the reader to its end, dropping the bytes that the position has
    /// passed, so that the UTF-8 check covers the whole text.
    fn read_to_end(&mut self) {
        loop {
            self.cursor = self.held.len();
            if !self.fill() {
                break;
            }
        }
        if self.ended && self.not_utf8_at.is_none() && self.checked < self.held.len() {
            // The text ends inside a character.
            self.not_utf8_at = Some(self.base + self.checked);
        }
    }

    /// Drop the held bytes that nothing needs any more.
    fn drop_passed_bytes(&mut self) {
        let keep_from = [Some(self.cursor), self.pinned, Some(self.checked)]
            .into_iter()
            .flatten()
            .min()
            .unwrap_or(0);
        if keep_from == 0 {
            return;
        }
        let _dropped = self.held.drain(..keep_from);
        self.base += keep_from;
        self.cursor -= keep_from;
        self.checked -= keep_from;
        self.pinned = self.pinned.map(|index| index - keep_from);
    }

    /// Read one block more. Gives false when no byte came: the end of the
    /// text, or a failed read.
    fn fill(&mut self) -> bool {
        if self.ended || self.failure.is_some() {
            return false;
        }
        self.drop_passed_bytes();
        let before = self.held.len();
        self.held.resize(before + STREAM_READ_BYTES, 0);
        let read = loop {
            match self.reader.read(&mut self.held[before..]) {
                Ok(count) => break count,
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
                Err(error) => {
                    self.held.truncate(before);
                    self.failure = Some(error);
                    return false;
                }
            }
        };
        self.held.truncate(before + read);
        self.total += read;
        match read {
            0 => {
                self.ended = true;
                false
            }
            _ => {
                self.check_utf8();
                true
            }
        }
    }

    /// Check the new bytes: UTF-8, with a character that the next block
    /// finishes left unchecked.
    fn check_utf8(&mut self) {
        if self.not_utf8_at.is_some() {
            self.checked = self.held.len();
            return;
        }
        match std::str::from_utf8(&self.held[self.checked..]) {
            Ok(_text) => self.checked = self.held.len(),
            Err(error) => {
                self.checked += error.valid_up_to();
                if error.error_len().is_some() {
                    self.not_utf8_at = Some(self.base + self.checked);
                    self.checked = self.held.len();
                }
            }
        }
    }
}

impl<R: std::io::Read> ByteSource for StreamSource<R> {
    fn peek_at(&mut self, ahead: usize) -> Option<u8> {
        while self.cursor + ahead >= self.held.len() {
            if !self.fill() {
                return None;
            }
        }
        Some(self.held[self.cursor + ahead])
    }

    fn advance(&mut self, count: usize) {
        self.cursor += count;
    }

    fn position(&self) -> usize {
        self.base + self.cursor
    }

    fn pin(&mut self) {
        self.pinned = Some(self.cursor);
    }

    fn pinned_text(&self) -> &[u8] {
        match self.pinned {
            Some(start) => &self.held[start..self.cursor],
            None => &[],
        }
    }

    fn unpin(&mut self) {
        self.pinned = None;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The text of a number token has the JSON number grammar, also where
    /// Rust's float parser reads it.
    #[test]
    fn a_number_token_text_holds_the_json_number_grammar() {
        let refused = [
            "5.", ".5", "+1", "01", "-01", "1e", "1e+", "1.e5", "-", "", "1 ", "0x10", "inf",
            "NaN", "1_0", "1.5.5", "--1",
        ];
        for text in refused {
            assert!(
                matches!(
                    check_number_token(text),
                    Err(NumberTokenRefused::NotANumber)
                ),
                "{text}",
            );
        }
        for text in ["0", "-0", "-12", "1.5", "-0.25e3", "1E+2", "5e-324"] {
            assert!(check_number_token(text).is_ok(), "{text}");
        }
    }

    /// What Python 0.7's `loads_json` does with a text, and what the core
    /// does. They differ only for a text with a key twice in one object.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Expected {
        Accept,
        Refuse,
        /// Python's `json.loads` keeps the last value; the core refuses.
        RefuseDecidedDuplicateKey,
    }

    /// The differential list: texts and Python 0.7 `loads_json` verdicts.
    const DIFFERENTIAL: &[(&str, Expected)] = &[
        // Scalars and containers that Python accepts.
        ("null", Expected::Accept),
        ("true", Expected::Accept),
        ("false", Expected::Accept),
        ("0", Expected::Accept),
        ("-0", Expected::Accept),
        ("1.5", Expected::Accept),
        ("-1.5e-3", Expected::Accept),
        ("1E5", Expected::Accept),
        ("1e+5", Expected::Accept),
        ("1e-400", Expected::Accept),
        ("123456789012345678901234567890", Expected::Accept),
        ("\"\"", Expected::Accept),
        ("\"a\\\"b\\\\c\\/d\\b\\f\\n\\r\\t\"", Expected::Accept),
        ("\"\\u00e9\\u20ac\"", Expected::Accept),
        ("\"\\ud83d\\ude00\"", Expected::Accept),
        ("\"\\uD83D\\uDE00\"", Expected::Accept),
        ("\"caf\u{e9} \u{1f600}\"", Expected::Accept),
        ("\"\u{7f}\"", Expected::Accept),
        ("[]", Expected::Accept),
        ("{}", Expected::Accept),
        (" \t\r\n[1, 2 ,3] \n", Expected::Accept),
        ("{\"a\": {\"b\": [1, {\"c\": null}]}}", Expected::Accept),
        ("{\"a\": 1, \"A\": 2}", Expected::Accept),
        // Python's json.loads accepts these, and loads_json refuses them.
        ("NaN", Expected::Refuse),
        ("Infinity", Expected::Refuse),
        ("-Infinity", Expected::Refuse),
        ("[NaN]", Expected::Refuse),
        ("1e400", Expected::Refuse),
        ("-1e400", Expected::Refuse),
        ("\"\\ud800\"", Expected::Refuse),
        ("\"\\udc00\"", Expected::Refuse),
        ("\"\\ud800\\u0041\"", Expected::Refuse),
        ("\"\\ud800x\"", Expected::Refuse),
        // Python's json.loads refuses these.
        ("", Expected::Refuse),
        ("   ", Expected::Refuse),
        ("\u{feff}{}", Expected::Refuse),
        ("01", Expected::Refuse),
        ("1.", Expected::Refuse),
        (".5", Expected::Refuse),
        ("+1", Expected::Refuse),
        ("1e", Expected::Refuse),
        ("-", Expected::Refuse),
        ("0x10", Expected::Refuse),
        ("[1,]", Expected::Refuse),
        ("{\"a\":1,}", Expected::Refuse),
        ("[1 2]", Expected::Refuse),
        ("{a: 1}", Expected::Refuse),
        ("{'a': 1}", Expected::Refuse),
        ("{\"a\" 1}", Expected::Refuse),
        ("{1: 2}", Expected::Refuse),
        ("[1] [2]", Expected::Refuse),
        ("True", Expected::Refuse),
        ("nul", Expected::Refuse),
        ("\"abc", Expected::Refuse),
        ("\"a\nb\"", Expected::Refuse),
        ("\"a\tb\"", Expected::Refuse),
        ("\"\\x41\"", Expected::Refuse),
        ("\"\\u12\"", Expected::Refuse),
        ("\"\\u12G4\"", Expected::Refuse),
        ("\u{a0}1", Expected::Refuse),
        ("[", Expected::Refuse),
        ("{\"a\":", Expected::Refuse),
        ("/* comment */ 1", Expected::Refuse),
        // Duplicate keys: decided refusal.
        ("{\"a\": 1, \"a\": 2}", Expected::RefuseDecidedDuplicateKey),
        (
            "{\"a\": 1, \"\\u0061\": 2}",
            Expected::RefuseDecidedDuplicateKey,
        ),
        (
            "[{\"k\": [], \"k\": {}}]",
            Expected::RefuseDecidedDuplicateKey,
        ),
    ];

    #[test]
    fn the_differential_list_matches_python_and_the_decided_key_rule() {
        for (text, expected) in DIFFERENTIAL {
            let outcome = check_json_text(text);
            match expected {
                Expected::Accept => assert_eq!(outcome, Ok(()), "{text:?}"),
                Expected::Refuse => assert!(
                    outcome.is_err()
                        && !matches!(outcome, Err(StrictJsonError::DuplicateKey { .. })),
                    "{text:?}: {outcome:?}",
                ),
                Expected::RefuseDecidedDuplicateKey => assert!(
                    matches!(outcome, Err(StrictJsonError::DuplicateKey { .. })),
                    "{text:?}: {outcome:?}",
                ),
            }
        }
    }

    #[test]
    fn each_refusal_names_its_rule() {
        let cases: &[(&str, StrictJsonError)] = &[
            ("", StrictJsonError::Empty),
            (
                "[NaN]",
                StrictJsonError::NonStandardConstant {
                    offset: 1,
                    constant: JsonConstant::Nan,
                },
            ),
            (
                "{\"a\":Infinity}",
                StrictJsonError::NonStandardConstant {
                    offset: 5,
                    constant: JsonConstant::Infinity,
                },
            ),
            (
                "[1,-Infinity]",
                StrictJsonError::NonStandardConstant {
                    offset: 3,
                    constant: JsonConstant::NegativeInfinity,
                },
            ),
            ("[1e400]", StrictJsonError::NonFiniteFloat { offset: 1 }),
            ("\"\\ud800\"", StrictJsonError::LoneSurrogate { offset: 0 }),
            (
                "{\"a\":1,\"a\":2}",
                StrictJsonError::DuplicateKey { offset: 7 },
            ),
            (
                "[1] x",
                StrictJsonError::Syntax {
                    offset: 4,
                    reason: SyntaxReason::TrailingData,
                },
            ),
            (
                "\"a\u{1}\"",
                StrictJsonError::Syntax {
                    offset: 2,
                    reason: SyntaxReason::ControlCharacterInString,
                },
            ),
        ];
        for (text, expected) in cases {
            assert_eq!(check_json_text(text).as_ref(), Err(expected), "{text:?}");
        }
    }

    /// The refusals that Python's reader words itself have Python's text
    /// (`clients/python/horsies/core/codec/json_value.py:156, 180, 294`), with no
    /// byte offset, as Python's text has none.
    #[test]
    fn the_refusals_that_python_words_have_python_s_text() {
        let cases: &[(&str, &str)] = &[
            (
                "{\"x\":NaN}",
                "Non-standard JSON constant is not allowed: NaN",
            ),
            (
                "{\"x\":Infinity}",
                "Non-standard JSON constant is not allowed: Infinity",
            ),
            (
                "[-Infinity]",
                "Non-standard JSON constant is not allowed: -Infinity",
            ),
            (
                "{\"x\":1e9999}",
                "JSON number is outside the finite binary64 range",
            ),
            ("-1e400", "JSON number is outside the finite binary64 range"),
            ("{\"x\":\"\\ud800\"}", "JSON string holds a lone surrogate"),
            ("\"\\udc00\"", "JSON string holds a lone surrogate"),
        ];
        for (text, expected) in cases {
            let refused = check_json_text(text).expect_err(text);
            assert_eq!(refused.to_string(), *expected, "{text:?}");
        }
    }

    /// Python's integer text limit: 4300 digits pass, 4301 do not; the sign
    /// does not count. A long float literal has no digit limit.
    #[test]
    fn integers_follow_pythons_digit_limit() {
        let at_limit = "9".repeat(MAX_INT_DIGITS);
        assert_eq!(check_json_text(&at_limit), Ok(()));
        assert_eq!(check_json_text(&format!("-{at_limit}")), Ok(()));
        assert_eq!(check_json_text(&format!("[{at_limit}]")), Ok(()));

        let over = "9".repeat(MAX_INT_DIGITS + 1);
        assert_eq!(
            check_json_text(&over),
            Err(StrictJsonError::IntegerTooLong { offset: 0 })
        );
        assert_eq!(
            check_json_text(&format!("[-{over}]")),
            Err(StrictJsonError::IntegerTooLong { offset: 1 })
        );

        let small_long_float = format!("0.{}1", "0".repeat(MAX_INT_DIGITS * 2));
        assert_eq!(check_json_text(&small_long_float), Ok(()));
        let huge_float = format!("{over}.0");
        assert_eq!(
            check_json_text(&huge_float),
            Err(StrictJsonError::NonFiniteFloat { offset: 0 })
        );
    }

    /// Python `MAX_JSON_DEPTH`: 300 nested containers pass, 301 do not.
    #[test]
    fn nesting_is_bounded_at_300() {
        let nested = |depth: usize| format!("{}{}", "[".repeat(depth), "]".repeat(depth));
        assert_eq!(check_json_text(&nested(MAX_JSON_DEPTH)), Ok(()));
        let too_deep = Err(StrictJsonError::TooDeep {
            limit: MAX_JSON_DEPTH,
        });
        assert_eq!(check_json_text(&nested(MAX_JSON_DEPTH + 1)), too_deep);
        let objects = format!(
            "{}1{}",
            "{\"k\":".repeat(MAX_JSON_DEPTH + 1),
            "}".repeat(MAX_JSON_DEPTH + 1)
        );
        assert_eq!(check_json_text(&objects), too_deep);
        // A text far deeper than the bound is refused without deep recursion.
        assert_eq!(check_json_text(&"[".repeat(1_000_000)), too_deep);
    }

    /// Python `MAX_TYPED_JSON_DEPTH`: a user value of 200 levels passes, 201
    /// do not; a stored text keeps room for the envelopes around it.
    #[test]
    fn a_user_value_is_bounded_at_200() {
        let nested = |depth: usize| format!("{}{}", "[".repeat(depth), "]".repeat(depth));
        assert_eq!(
            check_json_text_with(&nested(MAX_VALUE_JSON_DEPTH), TextRule::UserValue),
            Ok(())
        );
        assert_eq!(
            check_json_text_with(&nested(MAX_VALUE_JSON_DEPTH + 1), TextRule::UserValue),
            Err(StrictJsonError::TooDeep {
                limit: MAX_VALUE_JSON_DEPTH
            })
        );
        assert_eq!(check_json_text(&nested(MAX_VALUE_JSON_DEPTH + 1)), Ok(()));
    }

    /// Python `_scan_reserved_keys`: a user value with an engine key at any
    /// depth is refused; a stored text may hold one.
    #[test]
    fn a_user_value_holds_no_engine_key() {
        for (text, offset) in [
            ("{\"__h_task_result__\":true}", 1),
            ("[{\"a\":{\"__builtin_task_code__\":\"X\"}}]", 7),
            ("{\"\\u005f_horsies_x\":1}", 1),
        ] {
            assert_eq!(
                check_json_text_with(text, TextRule::UserValue),
                Err(StrictJsonError::EngineKey { offset }),
                "{text}"
            );
            assert_eq!(check_json_text(text), Ok(()), "{text}");
        }
        assert_eq!(
            check_json_text_with("{\"note\":\"__h_task_result__\"}", TextRule::UserValue),
            Ok(())
        );
    }

    /// Python `loads_json_bytes`: empty bytes and bytes that are not UTF-8
    /// are refused; the error names the byte, not the value.
    #[test]
    fn stored_payloads_are_utf8_and_not_empty() {
        assert_eq!(check_json_bytes(b""), Err(StrictJsonError::Empty));
        assert_eq!(
            check_json_bytes(b"[\"a\xff\"]"),
            Err(StrictJsonError::NotUtf8 { offset: 3 })
        );
        assert_eq!(check_json_bytes("{\"k\":\"\u{e9}\"}".as_bytes()), Ok(()));
        // UTF-16 with a byte order mark is not the declared codec.
        assert!(check_json_bytes(&[0xff, 0xfe, b'1', 0]).is_err());
    }

    /// The bytes of the string value of [`a_string_value_is_checked_without_a_copy`]:
    /// 1 MiB.
    const STRING_VALUE_BYTES: usize = 1024 * 1024;

    /// The most heap bytes that the check of a text may hold at one time
    /// above the text: the key set of an object and the text of its keys.
    const CHECK_OVERHEAD_BOUND_BYTES: isize = 4 * 1024;

    /// The check keeps the text of each object key and no copy of a string
    /// value. The peak of the thread's heap count during the check stays
    /// within [`CHECK_OVERHEAD_BOUND_BYTES`] for a value of 1 MiB, with and
    /// without escapes.
    #[test]
    fn a_string_value_is_checked_without_a_copy() {
        use crate::test_support::allocator::{
            held_bytes_of_this_thread, peak_bytes_of_this_thread, start_peak_of_this_thread,
        };
        let plain = "x".repeat(STRING_VALUE_BYTES);
        let escape = "\\u00e9";
        let escaped = escape.repeat(STRING_VALUE_BYTES / escape.len());
        for value in [plain, escaped] {
            let text = format!("{{\"key\":\"{value}\"}}");
            let before = held_bytes_of_this_thread();
            start_peak_of_this_thread();
            assert_eq!(check_json_text(&text), Ok(()));
            let peak = peak_bytes_of_this_thread() - before;
            assert!(
                peak <= CHECK_OVERHEAD_BOUND_BYTES,
                "the check of a string value of {} bytes held up to {peak} bytes at one time; \
                 the bound is {CHECK_OVERHEAD_BOUND_BYTES} bytes",
                value.len(),
            );
        }
    }

    /// A reader that gives at most `chunk` bytes per read, so that every
    /// token of a text straddles the edge of some read.
    struct Chunks<'a> {
        bytes: &'a [u8],
        chunk: usize,
    }

    impl std::io::Read for Chunks<'_> {
        fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
            let count = self.chunk.min(self.bytes.len()).min(buffer.len());
            buffer[..count].copy_from_slice(&self.bytes[..count]);
            self.bytes = &self.bytes[count..];
            Ok(count)
        }
    }

    /// The answer of the check over a reader of `chunk` bytes per read, as
    /// the refusal that it gives.
    fn over_a_reader(bytes: &[u8], rule: TextRule, chunk: usize) -> Result<(), StrictJsonError> {
        match check_json_reader_with(Chunks { bytes, chunk }, rule) {
            Ok(()) => Ok(()),
            Err(ReaderCheckError::Refused(refused)) => Err(refused),
            Err(ReaderCheckError::Read(failure)) => panic!("a read failed: {failure}"),
        }
    }

    /// The rule-check vectors of this module, read through a reader of 1, 3
    /// and 64 bytes per read: the same answer, with the same offset, as the
    /// check of the bytes in memory, under both rules.
    #[test]
    fn the_check_over_a_reader_answers_as_the_check_over_bytes() {
        let nested = |depth: usize| format!("{}1{}", "[".repeat(depth), "]".repeat(depth));
        let mut texts: Vec<Vec<u8>> = DIFFERENTIAL
            .iter()
            .map(|(text, _expected)| text.as_bytes().to_vec())
            .collect();
        for text in [
            nested(MAX_VALUE_JSON_DEPTH),
            nested(MAX_VALUE_JSON_DEPTH + 1),
            nested(MAX_JSON_DEPTH),
            nested(MAX_JSON_DEPTH + 1),
            "{\"__h_task_result__\":true}".to_owned(),
            "[{\"a\":{\"__builtin_task_code__\":\"X\"}}]".to_owned(),
            "{\"\\u005f_horsies_x\":1}".to_owned(),
            "{\"note\":\"__h_task_result__\"}".to_owned(),
            format!("[{}]", "9".repeat(MAX_INT_DIGITS + 1)),
            format!("[{}]", "9".repeat(MAX_INT_DIGITS)),
            "[1.5e-3,-0.25,1E5,12e+2,1e,1.]".to_owned(),
        ] {
            texts.push(text.into_bytes());
        }
        texts.extend([
            b"".to_vec(),
            b"[\"a\xff\"]".to_vec(),
            b"[".to_vec(),
            b"[1,\xc3]".to_vec(),
            b"[\"\xc3".to_vec(),
            b"{\"a\": 1,, \"b\": \"\xff\"}".to_vec(),
            "{\"k\":\"\u{e9}\u{20ac}\u{1f600}\"}".as_bytes().to_vec(),
        ]);
        for bytes in &texts {
            for rule in [TextRule::Stored, TextRule::UserValue] {
                let in_memory = check_json_bytes_with(bytes, rule);
                for chunk in [1, 3, 64] {
                    assert_eq!(
                        over_a_reader(bytes, rule, chunk),
                        in_memory,
                        "{:?} under {rule:?}, {chunk} bytes per read",
                        String::from_utf8_lossy(bytes),
                    );
                }
            }
        }
    }

    /// A text that is not UTF-8 is refused as such even when a grammar
    /// refusal comes first, as the check of a payload does, and a text that
    /// ends inside a character is not UTF-8.
    #[test]
    fn the_check_over_a_reader_refuses_a_text_that_is_not_utf8_before_the_grammar() {
        assert_eq!(
            over_a_reader(b"[1,,\xff]", TextRule::Stored, 2),
            Err(StrictJsonError::NotUtf8 { offset: 4 })
        );
        assert_eq!(
            over_a_reader(b"[\"\xe2\x82", TextRule::Stored, 1),
            Err(StrictJsonError::NotUtf8 { offset: 2 })
        );
        assert_eq!(
            over_a_reader(b"", TextRule::Stored, 4),
            Err(StrictJsonError::Empty)
        );
    }

    /// A reader that fails gives no verdict: the failure comes back.
    #[test]
    fn the_check_over_a_reader_gives_the_failure_of_the_reader() {
        struct Fails;

        impl std::io::Read for Fails {
            fn read(&mut self, _buffer: &mut [u8]) -> std::io::Result<usize> {
                Err(std::io::Error::other("the block source stopped"))
            }
        }

        match check_json_reader_with(Fails, TextRule::UserValue) {
            Err(ReaderCheckError::Read(failure)) => {
                assert_eq!(failure.to_string(), "the block source stopped");
            }
            other => panic!("the failure of the reader was not given: {other:?}"),
        }
    }

    /// The check over a reader holds one block of a long string, not the
    /// string: the peak of the thread's heap count for a value of 8 MiB
    /// stays within the blocks of the check.
    #[test]
    fn the_check_over_a_reader_holds_one_block_of_a_long_string() {
        use crate::test_support::allocator::{
            held_bytes_of_this_thread, peak_bytes_of_this_thread, start_peak_of_this_thread,
        };
        let value = "x".repeat(8 * STRING_VALUE_BYTES);
        let text = format!("[\"{value}\"]");
        let before = held_bytes_of_this_thread();
        start_peak_of_this_thread();
        assert_eq!(
            over_a_reader(text.as_bytes(), TextRule::UserValue, 8192),
            Ok(())
        );
        let peak = peak_bytes_of_this_thread() - before;
        let bound = isize::try_from(4 * STREAM_READ_BYTES).expect("the bound fits an isize");
        assert!(
            peak <= bound,
            "the check held up to {peak} bytes at one time; the bound is {bound} bytes",
        );
    }

    /// CD-01 exact-count test: checking 100 nested 4-key unescaped objects
    /// borrows keys directly from `SliceSource` into inline stack slots with
    /// 0 heap allocations, while still catching duplicates above the inline
    /// threshold and across escaped keys.
    #[test]
    fn cd01_check_json_text_on_nested_unescaped_objects_makes_zero_allocs() {
        use crate::test_support::allocator::alloc_count_of_this_thread;

        let mut json = String::new();
        for i in 0..100 {
            json.push_str(&format!(r#"{{"id":{i},"flag":true,"rate":1.25,"next":"#));
        }
        json.push_str("null");
        for _ in 0..100 {
            json.push('}');
        }

        let before = alloc_count_of_this_thread();
        assert_eq!(check_json_text(&json), Ok(()));
        assert_eq!(check_json_text_with(&json, TextRule::UserValue), Ok(()));
        let allocs = alloc_count_of_this_thread() - before;
        assert_eq!(
            allocs, 0,
            "check_json_text on 100 nested 4-key unescaped objects must make 0 heap allocs, got {allocs}"
        );

        // Verify duplicate detection across inline (<= 8), spilled (> 8), and escaped keys.
        assert!(matches!(
            check_json_text(r#"{"a":1,"b":2,"a":3}"#),
            Err(StrictJsonError::DuplicateKey { .. })
        ));
        assert!(matches!(
            check_json_text(
                r#"{"k0":0,"k1":1,"k2":2,"k3":3,"k4":4,"k5":5,"k6":6,"k7":7,"k8":8,"k9":9,"k3":99}"#
            ),
            Err(StrictJsonError::DuplicateKey { .. })
        ));
        assert!(matches!(
            check_json_text(r#"{"a":1,"\u0061":2}"#),
            Err(StrictJsonError::DuplicateKey { .. })
        ));
    }
}
