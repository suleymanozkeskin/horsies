//! The strict JSON read rule of the core (Python `core/codec/json_io.py`,
//! `loads_json` and `loads_json_bytes`), and the single shared streaming byte
//! scanner used by both the core and `type_plan::check_bytes`.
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
//! - A payload that is not UTF-8 is refused for `NotUtf8` first; a UTF-8 text
//!   with several faults is refused for the first fault in the order of its
//!   text, with the same variant, text and byte offset across clients.
//!
//! A value text that user code built has two more rules ([`TextRule::UserValue`],
//! `super::user_value`): at most [`MAX_VALUE_JSON_DEPTH`] levels, and no key
//! that only the engine writes.
//!
//! How the check of a text in memory stays fast:
//!
//! - One step of a string looks at 16 bytes (`super::plain_bytes`).
//! - It allocates nothing for a usual text ([`TextCheck`]).
//! - It reads the value of a number only when the digits do not show that
//!   binary64 holds it.

use std::borrow::Cow;
use std::collections::hash_map::RandomState;
use std::hash::BuildHasher;
use std::ops::Range;
use std::sync::OnceLock;

use super::plain_bytes::{end_in_chunk, end_of_plain_bytes, CHUNK_BYTES};
use super::user_value::{is_engine_key, MAX_VALUE_JSON_DEPTH};

/// The deepest nesting of arrays and objects that the boundary accepts
/// (Python `MAX_JSON_DEPTH`).
pub const MAX_JSON_DEPTH: usize = 300;

/// The most digits of an integer (Python `sys.get_int_max_str_digits()`
/// default). The sign does not count.
pub const MAX_INT_DIGITS: usize = 4300;

/// An object with at most this many keys finds a repeated key by a look at the
/// tag of each key before it ([`key_tag`]). A larger object gets a hash table.
/// Engine tuning: the answer is the same with each value.
const KEYS_LINEAR_THRESHOLD: usize = 16;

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
    pub const fn max_depth(self) -> usize {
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
pub struct TextShape {
    /// The deepest nesting of arrays and objects: the outermost one is level
    /// 1; a text with no array and no object is level 0.
    pub(crate) deepest: usize,
    /// The first key, in text order, that only the engine writes.
    pub(crate) engine_key: Option<EngineKeyFound>,
}

/// A key that only the engine writes, and where it stands beside the depth of its text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct EngineKeyFound {
    pub key: String,
    /// The deepest nesting before the key, with the object that holds it.
    pub(crate) deepest_before: usize,
}

/// The shape of a text that passes the strict read rule of a stored text.
///
/// Errors: the refusal of [`check_json_text`]. Pure.
pub fn text_shape(text: &str) -> Result<TextShape, StrictJsonError> {
    read_text(text, TextRule::Stored)
}

/// The member keys and value byte ranges of the top-level JSON object `text`
/// that passed the strict read rule. One reader checks the text and finds the
/// member text; no second JSON parser reads it. Pure.
pub(crate) fn stored_object_member_ranges(
    text: &str,
) -> Result<Vec<(String, Range<usize>)>, StrictJsonError> {
    let mut keys = KeyTracker::new();
    let mut check = TextCheck::<false>::at_the_bracket(text, b'{', &mut keys)?;
    let members = check.members()?;
    check.scanner.expect_eof()?;
    Ok(members)
}

/// The byte ranges of the items of the top-level JSON array `text` that
/// passed the strict read rule. One reader checks the text and finds the item
/// text. Pure.
pub(crate) fn stored_array_item_ranges(text: &str) -> Result<Vec<Range<usize>>, StrictJsonError> {
    let mut keys = KeyTracker::new();
    let mut check = TextCheck::<false>::at_the_bracket(text, b'[', &mut keys)?;
    let items = check.items()?;
    check.scanner.expect_eof()?;
    Ok(items)
}

// --- The keys of the open objects ---

fn hash_state() -> &'static RandomState {
    static STATE: OnceLock<RandomState> = OnceLock::new();
    STATE.get_or_init(RandomState::new)
}

#[inline]
fn hash_key_bytes(bytes: &[u8]) -> u64 {
    hash_state().hash_one(bytes)
}

/// The tag of `key`: two keys with other tags are not equal. Two with equal
/// tags need a comparison of their bytes. Pure.
///
/// A key of at most 8 bytes is its tag, as a number whose lowest byte is the
/// first one. The tag of a longer key mixes its first and its last 8 bytes, so
/// neither an equal start nor an equal end gives two keys one tag.
#[inline]
fn key_tag(key: &[u8]) -> u64 {
    let length = key.len();
    if let (Some(first), Some(last)) = (key.first_chunk::<8>(), key.last_chunk::<8>()) {
        let first = u64::from_le_bytes(*first);
        return match length {
            8 => first,
            _ => first ^ u64::from_le_bytes(*last).rotate_left(TAG_ROTATION),
        };
    }
    if let (Some(first), Some(last)) = (key.first_chunk::<4>(), key.last_chunk::<4>()) {
        let last = u64::from(u32::from_le_bytes(*last));
        return u64::from(u32::from_le_bytes(*first)) | (last << (8 * (length - 4)));
    }
    key.iter()
        .rev()
        .fold(0, |tag, byte| (tag << 8) | u64::from(*byte))
}

/// [`key_tag`] of the first `length` bytes of `chunk`, at most 15. Pure.
#[inline]
const fn tag_in_chunk(chunk: &[u8; CHUNK_BYTES], length: usize) -> u64 {
    let bytes = u128::from_le_bytes(*chunk);
    let first = bytes as u64;
    match length {
        0 => 0,
        1..=8 => first & (u64::MAX >> (64 - 8 * length)),
        _ => first ^ ((bytes >> (8 * (length - 8))) as u64).rotate_left(TAG_ROTATION),
    }
}

/// The turn of the last bytes of a long key in its tag. Engine tuning: any
/// value that is no multiple of 8 keeps two parts of plain text apart.
const TAG_ROTATION: u32 = 17;

/// Where an object key's unescaped UTF-8 bytes live.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeySpan {
    /// Borrowed directly from the input byte slice (unescaped key, zero copy).
    Input { start: usize, len: usize },
    /// Stored in `KeyTracker::arena` (escaped key or streamed input).
    Arena { start: usize, len: usize },
}

impl KeySpan {
    pub(super) const EMPTY: Self = Self::Input { start: 0, len: 0 };
}

#[derive(Clone, Copy)]
struct KeyEntry {
    /// The tag of the key ([`key_tag`]), or its hash ([`hash_key_bytes`]) once
    /// its object has a hash table.
    tag: u64,
    span: KeySpan,
}

/// Scope mark for one open JSON object in [`KeyTracker`].
#[derive(Clone, Copy)]
pub struct ObjectKeyMark {
    first_entry: usize,
    arena_len: usize,
    /// Active pooled open-addressed hash table index when the object exceeds
    /// [`KEYS_LINEAR_THRESHOLD`] keys.
    table_slot: Option<usize>,
}

/// Reusable duplicate-key tracker shared by `strict_read` and `type_plan`.
///
/// - Zero `String` allocations per key (borrows unescaped slices from input;
///   escaped/streamed keys append to a single reusable `arena`).
/// - Zero `HashSet` allocations for objects with `<= 16` keys (flat hash scan).
/// - Reusable open-addressed index tables for larger objects (`> 16` keys).
pub(super) struct KeyTracker {
    entries: Vec<KeyEntry>,
    pub(super) arena: Vec<u8>,
    /// Pool of open-addressed power-of-2 tables storing `local_index + 1`
    /// (`0` = empty slot). Active tables are marked in `table_in_use`.
    tables: Vec<Vec<u32>>,
    table_in_use: Vec<bool>,
}

impl KeyTracker {
    pub fn new() -> Self {
        Self {
            entries: Vec::new(),
            arena: Vec::new(),
            tables: Vec::new(),
            table_in_use: Vec::new(),
        }
    }

    #[inline]
    pub fn enter(&self) -> ObjectKeyMark {
        ObjectKeyMark {
            first_entry: self.entries.len(),
            arena_len: self.arena.len(),
            table_slot: None,
        }
    }

    #[inline]
    pub fn exit(&mut self, mark: ObjectKeyMark) {
        self.entries.truncate(mark.first_entry);
        self.arena.truncate(mark.arena_len);
        if let Some(slot) = mark.table_slot {
            self.tables[slot].fill(0);
            self.table_in_use[slot] = false;
        }
    }

    #[inline]
    pub(super) fn span_bytes<'a>(&'a self, input: &'a [u8], span: KeySpan) -> &'a [u8] {
        match span {
            KeySpan::Input { start, len } => &input[start..start + len],
            KeySpan::Arena { start, len } => &self.arena[start..start + len],
        }
    }

    #[inline]
    pub(super) fn span_str<'a>(&'a self, input: &'a [u8], span: KeySpan) -> &'a str {
        let bytes = self.span_bytes(input, span);
        std::str::from_utf8(bytes).unwrap_or("")
    }

    /// Record `span` in the current object. Returns `true` if the key is new,
    /// `false` if an equal key was already seen in this object.
    pub fn insert(&mut self, mark: &mut ObjectKeyMark, input: &[u8], span: KeySpan) -> bool {
        let bytes = self.span_bytes(input, span);
        if let Some(slot) = mark.table_slot {
            let hash = hash_key_bytes(bytes);
            return self.insert_into_table(mark, slot, input, hash, span);
        }

        let tag = key_tag(bytes);
        let existing = &self.entries[mark.first_entry..];
        for entry in existing {
            if entry.tag == tag && self.span_bytes(input, entry.span) == bytes {
                return false;
            }
        }

        if existing.len() >= KEYS_LINEAR_THRESHOLD {
            let hash = hash_key_bytes(bytes);
            let slot = self.acquire_table(mark.first_entry, input);
            mark.table_slot = Some(slot);
            return self.insert_into_table(mark, slot, input, hash, span);
        }

        self.entries.push(KeyEntry { tag, span });
        true
    }

    /// Give the open object a hash table with its keys, whose entries get their
    /// hash in place of their tag.
    fn acquire_table(&mut self, first_entry: usize, input: &[u8]) -> usize {
        let count = self.entries.len() - first_entry;
        let needed_cap = (count * 2 + 2).next_power_of_two().max(64);
        let slot = match self.table_in_use.iter().position(|used| !*used) {
            Some(idx) => {
                self.table_in_use[idx] = true;
                if self.tables[idx].len() < needed_cap {
                    self.tables[idx].resize(needed_cap, 0);
                }
                idx
            }
            None => {
                let idx = self.tables.len();
                self.tables.push(vec![0u32; needed_cap]);
                self.table_in_use.push(true);
                idx
            }
        };

        let mask = self.tables[slot].len() - 1;
        for local_idx in 0..count {
            let entry = self.entries[first_entry + local_idx];
            let h = hash_key_bytes(self.span_bytes(input, entry.span));
            self.entries[first_entry + local_idx].tag = h;
            let mut pos = (h as usize) & mask;
            while self.tables[slot][pos] != 0 {
                pos = (pos + 1) & mask;
            }
            self.tables[slot][pos] = (local_idx + 1) as u32;
        }
        slot
    }

    fn insert_into_table(
        &mut self,
        mark: &ObjectKeyMark,
        slot: usize,
        input: &[u8],
        hash: u64,
        span: KeySpan,
    ) -> bool {
        let count = self.entries.len() - mark.first_entry;
        if (count + 1) * 2 > self.tables[slot].len() {
            self.grow_table(mark.first_entry, slot);
        }
        let new_bytes = match span {
            KeySpan::Input { start, len } => &input[start..start + len],
            KeySpan::Arena { start, len } => &self.arena[start..start + len],
        };
        let mask = self.tables[slot].len() - 1;
        let mut pos = (hash as usize) & mask;
        loop {
            let cell = self.tables[slot][pos];
            if cell == 0 {
                let local_idx = self.entries.len() - mark.first_entry;
                self.entries.push(KeyEntry { tag: hash, span });
                self.tables[slot][pos] = (local_idx + 1) as u32;
                return true;
            }
            let entry = self.entries[mark.first_entry + (cell as usize - 1)];
            if entry.tag == hash {
                let existing_bytes = match entry.span {
                    KeySpan::Input { start, len } => &input[start..start + len],
                    KeySpan::Arena { start, len } => &self.arena[start..start + len],
                };
                if existing_bytes == new_bytes {
                    return false;
                }
            }
            pos = (pos + 1) & mask;
        }
    }

    fn grow_table(&mut self, first_entry: usize, slot: usize) {
        let new_cap = (self.tables[slot].len() * 2).max(64);
        let mut fresh = vec![0u32; new_cap];
        let mask = new_cap - 1;
        let count = self.entries.len() - first_entry;
        for local_idx in 0..count {
            let h = self.entries[first_entry + local_idx].tag;
            let mut pos = (h as usize) & mask;
            while fresh[pos] != 0 {
                pos = (pos + 1) & mask;
            }
            fresh[pos] = (local_idx + 1) as u32;
        }
        self.tables[slot] = fresh;
    }
}

// --- Shared zero-copy slice scanner (`StrictScanner`) ---

/// Kind of the next JSON token.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum JsonKind {
    Null,
    Bool,
    Number,
    String,
    Array,
    Object,
}

impl JsonKind {
    pub const fn found_name(self, is_float: bool) -> &'static str {
        match self {
            Self::Null => "null",
            Self::Bool => "bool",
            Self::Number => {
                if is_float {
                    "float"
                } else {
                    "int"
                }
            }
            Self::String => "str",
            Self::Array => "list",
            Self::Object => "dict",
        }
    }
}

/// Scanned JSON number with its exact byte range in the input buffer.
#[derive(Debug, Clone)]
pub(super) struct ScannedNumber<'a> {
    pub range: Range<usize>,
    pub(super) lexeme: &'a str,
    pub kind: NumKind<'a>,
}

#[derive(Debug, Clone, Copy)]
pub enum NumKind<'a> {
    I64(i64),
    U64(u64),
    BigInt(&'a str),
    Float(f64),
}

impl NumKind<'_> {
    pub(super) const fn is_float(&self) -> bool {
        matches!(self, Self::Float(_))
    }

    pub const fn found_name(&self) -> &'static str {
        if self.is_float() {
            "float"
        } else {
            "int"
        }
    }
}

/// What ends the plain bytes of a string.
enum AfterPlain {
    /// The quote that closes the string.
    EndOfString,
    /// The backslash of an escape.
    Escape,
}

/// What the digits of a number tell about its value.
enum NumberDigits {
    /// It has no fraction and no exponent, and this many digits.
    Integer { digits: usize },
    /// A float that is finite as a binary64, by the count of its digits.
    SmallFloat,
    /// A float whose value tells whether binary64 holds it.
    OtherFloat,
}

/// The exponent of a number.
enum Exponent {
    None,
    Negative,
    /// With a plus or with no sign.
    Positive,
}

/// A number with at most this many digits before its point is finite as a
/// binary64: 10 to this power is its largest power of ten.
const DIGITS_THAT_BINARY64_HOLDS: usize = f64::MAX_10_EXP as usize;

/// The place behind the digits of `bytes` from `at` on. Pure.
#[inline(always)]
fn after_digits(bytes: &[u8], mut at: usize) -> usize {
    while bytes.get(at).is_some_and(u8::is_ascii_digit) {
        at += 1;
    }
    at
}

/// The value of the integer `lexeme`, which has `digits` digits after its
/// sign, or `None` for more than [`MAX_INT_DIGITS`]. Pure.
#[inline]
fn integer_kind(lexeme: &str, digits: usize) -> Option<NumKind<'_>> {
    if digits > MAX_INT_DIGITS {
        return None;
    }
    if let Ok(value) = lexeme.parse::<i64>() {
        return Some(NumKind::I64(value));
    }
    Some(match lexeme.parse::<u64>() {
        Ok(value) => NumKind::U64(value),
        Err(_) => NumKind::BigInt(lexeme),
    })
}

/// Single shared strict UTF-8 JSON slice scanner for `strict_read` and `type_plan`.
pub(super) struct StrictScanner<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> StrictScanner<'a> {
    #[inline]
    pub fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, pos: 0 }
    }

    #[inline]
    pub(super) fn from_pos(bytes: &'a [u8], pos: usize) -> Self {
        Self { bytes, pos }
    }

    #[inline]
    pub fn bytes(&self) -> &'a [u8] {
        self.bytes
    }

    #[inline]
    pub fn pos(&self) -> usize {
        self.pos
    }

    #[inline]
    pub(super) fn set_pos(&mut self, pos: usize) {
        self.pos = pos;
    }

    #[inline]
    pub(super) fn syntax(&self, reason: SyntaxReason) -> StrictJsonError {
        StrictJsonError::Syntax {
            offset: self.pos,
            reason,
        }
    }

    /// Move past white space. A stored text has none between its tokens, and
    /// each token starts with a byte above the space, so one look is enough.
    #[inline]
    pub(super) fn skip_ws(&mut self) {
        if self.byte().is_some_and(|byte| byte <= b' ') {
            self.skip_ws_that_is_there();
        }
    }

    #[cold]
    #[inline(never)]
    fn skip_ws_that_is_there(&mut self) {
        while let Some(b' ' | b'\t' | b'\n' | b'\r') = self.byte() {
            self.pos += 1;
        }
    }

    /// The byte at the scanner, or `None` at the end of the text.
    #[inline]
    fn byte(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    /// The refusal of the byte at the scanner, or of the end of the text there.
    #[cold]
    pub(super) fn unexpected(&self) -> StrictJsonError {
        match self.byte() {
            None => self.syntax(SyntaxReason::UnexpectedEnd),
            Some(_) => self.syntax(SyntaxReason::UnexpectedCharacter),
        }
    }

    /// The refusal of a text that has no value at the scanner.
    #[cold]
    fn no_value(&self) -> StrictJsonError {
        let rest = &self.bytes[self.pos..];
        [
            JsonConstant::Nan,
            JsonConstant::Infinity,
            JsonConstant::NegativeInfinity,
        ]
        .into_iter()
        .find(|constant| rest.starts_with(constant.as_str().as_bytes()))
        .map_or_else(
            || self.unexpected(),
            |constant| StrictJsonError::NonStandardConstant {
                offset: self.pos,
                constant,
            },
        )
    }

    #[inline]
    pub(super) fn peek_byte(&mut self) -> Option<u8> {
        self.skip_ws();
        self.byte()
    }

    #[inline]
    pub(super) fn consume_byte(&mut self, expected: u8) -> bool {
        self.skip_ws();
        if self.bytes.get(self.pos) == Some(&expected) {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    #[inline]
    pub(super) fn expect_eof(&mut self) -> Result<(), StrictJsonError> {
        self.skip_ws();
        if self.pos == self.bytes.len() {
            Ok(())
        } else {
            Err(self.syntax(SyntaxReason::TrailingData))
        }
    }

    #[inline]
    pub(super) fn peek_kind(&mut self) -> Result<JsonKind, StrictJsonError> {
        self.skip_ws();
        match self.byte() {
            Some(b'n') => Ok(JsonKind::Null),
            Some(b't' | b'f') => Ok(JsonKind::Bool),
            Some(b'"') => Ok(JsonKind::String),
            Some(b'[') => Ok(JsonKind::Array),
            Some(b'{') => Ok(JsonKind::Object),
            Some(b'-') if self.is_negative_infinity() => Err(self.no_value()),
            Some(b'-' | b'0'..=b'9') => Ok(JsonKind::Number),
            Some(_) | None => Err(self.no_value()),
        }
    }

    fn is_negative_infinity(&self) -> bool {
        self.bytes[self.pos..].starts_with(b"-Infinity")
    }

    /// Move past the word `word`, whose first byte is at the scanner.
    #[inline]
    fn word(&mut self, word: &[u8]) -> Result<(), StrictJsonError> {
        match self.bytes[self.pos..].starts_with(word) {
            true => {
                self.pos += word.len();
                Ok(())
            }
            false => Err(self.unexpected()),
        }
    }

    #[inline]
    pub(super) fn scan_null(&mut self) -> Result<(), StrictJsonError> {
        self.skip_ws();
        if self.bytes[self.pos..].starts_with(b"null") {
            self.pos += 4;
            Ok(())
        } else {
            Err(self.syntax(SyntaxReason::UnexpectedCharacter))
        }
    }

    #[inline]
    pub(super) fn scan_bool(&mut self) -> Result<bool, StrictJsonError> {
        self.skip_ws();
        let rest = &self.bytes[self.pos..];
        if rest.starts_with(b"true") {
            self.pos += 4;
            Ok(true)
        } else if rest.starts_with(b"false") {
            self.pos += 5;
            Ok(false)
        } else {
            Err(self.syntax(SyntaxReason::UnexpectedCharacter))
        }
    }

    /// Check the next string and move past it.
    #[inline]
    pub(super) fn skip_string(&mut self) -> Result<(), StrictJsonError> {
        match self.peek_byte() {
            Some(b'"') => self.string(),
            Some(_) | None => Err(self.unexpected()),
        }
    }

    /// Check the string whose first quote is at the scanner, and move past it.
    #[inline(always)]
    fn string(&mut self) -> Result<(), StrictJsonError> {
        let string_start = self.pos;
        self.pos += 1;
        match self.plain_part()? {
            (_, AfterPlain::EndOfString) => Ok(()),
            (_, AfterPlain::Escape) => self.string_from_its_escape(string_start),
        }
    }

    #[cold]
    #[inline(never)]
    fn string_from_its_escape(&mut self, string_start: usize) -> Result<(), StrictJsonError> {
        loop {
            let _character = self.scan_escape(string_start)?;
            match self.plain_part()? {
                (_, AfterPlain::EndOfString) => return Ok(()),
                (_, AfterPlain::Escape) => {}
            }
        }
    }

    /// The plain bytes of the open string from the scanner on, and what ends
    /// them. Moves past the quote or the backslash behind them.
    #[inline(always)]
    fn plain_part(&mut self) -> Result<(&'a [u8], AfterPlain), StrictJsonError> {
        let rest = &self.bytes[self.pos..];
        let Some(length) = end_of_plain_bytes(rest) else {
            self.pos = self.bytes.len();
            return Err(self.syntax(SyntaxReason::UnexpectedEnd));
        };
        let after = match rest[length] {
            b'"' => AfterPlain::EndOfString,
            b'\\' => AfterPlain::Escape,
            _ => {
                self.pos += length;
                return Err(self.syntax(SyntaxReason::ControlCharacterInString));
            }
        };
        self.pos += length + 1;
        Ok((&rest[..length], after))
    }

    /// The object key at the scanner when it has no escape. Moves past it.
    ///
    /// `None`: the key has an escape. The scanner did not move.
    #[inline(always)]
    fn plain_key(&mut self) -> Result<Option<PlainKey>, StrictJsonError> {
        if self.byte() != Some(b'"') {
            return Err(self.unexpected());
        }
        let start = self.pos + 1;
        let rest = &self.bytes[start..];
        // Most keys end inside the first step, and its bytes hold their tag.
        let first_step = rest.first_chunk().and_then(|chunk| {
            end_in_chunk(chunk).map(|length| (length, tag_in_chunk(chunk, length)))
        });
        let (length, tag) = match first_step {
            Some(found) => found,
            None => match end_of_plain_bytes(rest) {
                Some(length) => (length, key_tag(&rest[..length])),
                None => {
                    self.pos = self.bytes.len();
                    return Err(self.syntax(SyntaxReason::UnexpectedEnd));
                }
            },
        };
        match rest[length] {
            b'"' => {
                self.pos = start + length + 1;
                Ok(Some(PlainKey { start, length, tag }))
            }
            b'\\' => Ok(None),
            _ => {
                self.pos = start + length;
                Err(self.syntax(SyntaxReason::ControlCharacterInString))
            }
        }
    }

    /// Check the next object key and move past it. A key with an escape goes to
    /// `arena` without its escapes; any other key stays in the text.
    #[inline]
    pub(super) fn scan_key_span(
        &mut self,
        arena: &mut Vec<u8>,
    ) -> Result<KeySpan, StrictJsonError> {
        let string_start = self.first_quote()?;
        let start = self.pos;
        let (plain, after) = self.plain_part()?;
        match after {
            AfterPlain::EndOfString => Ok(KeySpan::Input {
                start,
                len: plain.len(),
            }),
            AfterPlain::Escape => {
                let start = arena.len();
                arena.extend_from_slice(plain);
                self.scan_escaped_tail(string_start, arena)?;
                Ok(KeySpan::Arena {
                    start,
                    len: arena.len() - start,
                })
            }
        }
    }

    /// Read the name of a member and its colon, and record the name in the
    /// object of `mark`.
    #[inline]
    pub(super) fn read_member_name(
        &mut self,
        keys: &mut KeyTracker,
        mark: &mut ObjectKeyMark,
        rule: TextRule,
    ) -> Result<KeySpan, StrictJsonError> {
        self.skip_ws();
        let offset = self.pos;
        let span = self.scan_key_span(&mut keys.arena)?;
        if rule == TextRule::UserValue && is_engine_key(keys.span_str(self.bytes, span)) {
            return Err(StrictJsonError::EngineKey { offset });
        }
        if !keys.insert(mark, self.bytes, span) {
            return Err(StrictJsonError::DuplicateKey { offset });
        }
        match self.consume_byte(b':') {
            true => Ok(span),
            false => Err(self.unexpected()),
        }
    }

    /// Move past white space and the first quote of a string. Gives the place
    /// of the quote.
    #[inline]
    fn first_quote(&mut self) -> Result<usize, StrictJsonError> {
        match self.consume_byte(b'"') {
            true => Ok(self.pos - 1),
            false => Err(self.unexpected()),
        }
    }

    /// Scan a JSON string, borrowing directly from input when unescaped or
    /// unescaping via `scratch` when escapes are present.
    #[inline]
    pub(super) fn scan_str(
        &mut self,
        scratch: &mut Vec<u8>,
    ) -> Result<Cow<'a, str>, StrictJsonError> {
        let string_start = self.first_quote()?;
        let not_utf8 = |_| StrictJsonError::Syntax {
            offset: string_start,
            reason: SyntaxReason::InvalidEscape,
        };
        let (plain, after) = self.plain_part()?;
        match after {
            AfterPlain::EndOfString => std::str::from_utf8(plain)
                .map(Cow::Borrowed)
                .map_err(not_utf8),
            AfterPlain::Escape => {
                scratch.clear();
                scratch.extend_from_slice(plain);
                self.scan_escaped_tail(string_start, scratch)?;
                std::str::from_utf8(scratch)
                    .map(|text| Cow::Owned(text.to_owned()))
                    .map_err(not_utf8)
            }
        }
    }

    /// The rest of a string from its first escape on, whose backslash is behind
    /// the scanner: appends the text without its escapes to `out`.
    #[cold]
    fn scan_escaped_tail(
        &mut self,
        string_start: usize,
        out: &mut Vec<u8>,
    ) -> Result<(), StrictJsonError> {
        loop {
            let character = self.scan_escape(string_start)?;
            out.extend_from_slice(character.encode_utf8(&mut [0; 4]).as_bytes());
            let (plain, after) = self.plain_part()?;
            out.extend_from_slice(plain);
            match after {
                AfterPlain::EndOfString => return Ok(()),
                AfterPlain::Escape => {}
            }
        }
    }

    #[inline]
    fn scan_escape(&mut self, string_start: usize) -> Result<char, StrictJsonError> {
        let Some(&esc) = self.bytes.get(self.pos) else {
            return Err(self.syntax(SyntaxReason::UnexpectedEnd));
        };
        let simple = match esc {
            b'"' => Some('"'),
            b'\\' => Some('\\'),
            b'/' => Some('/'),
            b'b' => Some('\u{8}'),
            b'f' => Some('\u{c}'),
            b'n' => Some('\n'),
            b'r' => Some('\r'),
            b't' => Some('\t'),
            b'u' => None,
            _ => return Err(self.syntax(SyntaxReason::InvalidEscape)),
        };
        self.pos += 1;
        match simple {
            Some(ch) => Ok(ch),
            None => self.scan_unicode_escape(string_start),
        }
    }

    fn scan_unicode_escape(&mut self, string_start: usize) -> Result<char, StrictJsonError> {
        let lone = StrictJsonError::LoneSurrogate {
            offset: string_start,
        };
        let first = self.scan_hex4()?;
        let code_point = match first {
            0xD800..=0xDBFF => {
                if !self.bytes[self.pos..].starts_with(b"\\u") {
                    return Err(lone);
                }
                self.pos += 2;
                let second = self.scan_hex4()?;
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

    fn scan_hex4(&mut self) -> Result<u16, StrictJsonError> {
        let mut value: u16 = 0;
        for ahead in 0..4 {
            let Some(&b) = self.bytes.get(self.pos + ahead) else {
                return Err(self.syntax(SyntaxReason::InvalidEscape));
            };
            let digit = match b {
                b'0'..=b'9' => u16::from(b - b'0'),
                b'a'..=b'f' => u16::from(b - b'a' + 10),
                b'A'..=b'F' => u16::from(b - b'A' + 10),
                _ => return Err(self.syntax(SyntaxReason::InvalidEscape)),
            };
            value = (value << 4) | digit;
        }
        self.pos += 4;
        Ok(value)
    }

    /// Scan and validate one JSON number token, enforcing `MAX_INT_DIGITS` and
    /// finite binary64 floats with the exact error variants and byte offsets.
    #[inline]
    pub(super) fn scan_number(&mut self) -> Result<ScannedNumber<'a>, StrictJsonError> {
        self.skip_ws();
        let start = self.pos;
        let digits = self.number_digits()?;
        let lexeme = self.lexeme_from(start)?;
        let kind = match digits {
            NumberDigits::Integer { digits } => integer_kind(lexeme, digits)
                .ok_or(StrictJsonError::IntegerTooLong { offset: start })?,
            NumberDigits::SmallFloat | NumberDigits::OtherFloat => {
                NumKind::Float(self.float_from(start)?)
            }
        };
        Ok(ScannedNumber {
            range: start..self.pos,
            lexeme,
            kind,
        })
    }

    /// Check the number at the scanner, which starts with `-` or a digit, and
    /// move past it. Its value is read only when its digits do not show that
    /// binary64 holds it.
    #[inline(always)]
    fn skip_number(&mut self) -> Result<(), StrictJsonError> {
        let start = self.pos;
        match self.number_digits()? {
            NumberDigits::Integer { digits } if digits > MAX_INT_DIGITS => {
                Err(StrictJsonError::IntegerTooLong { offset: start })
            }
            NumberDigits::Integer { .. } | NumberDigits::SmallFloat => Ok(()),
            NumberDigits::OtherFloat => self.float_from(start).map(|_finite| ()),
        }
    }

    /// Move past the number at the scanner by the grammar of RFC 8259.
    #[inline(always)]
    fn number_digits(&mut self) -> Result<NumberDigits, StrictJsonError> {
        let bytes = self.bytes;
        let is_digit_at = |at: usize| bytes.get(at).is_some_and(u8::is_ascii_digit);
        if self.byte() == Some(b'-') {
            if self.is_negative_infinity() {
                return Err(self.no_value());
            }
            self.pos += 1;
        }
        let start = self.pos;
        let mut at = match bytes.get(start) {
            Some(b'0') => start + 1,
            Some(b'1'..=b'9') => after_digits(bytes, start),
            Some(_) => return Err(self.syntax(SyntaxReason::InvalidNumber)),
            None => return Err(self.syntax(SyntaxReason::UnexpectedEnd)),
        };
        let digits = at - start;
        // `1.` and `1e` are the number `1` with other data behind it: a
        // fraction and an exponent have a digit.
        let has_fraction = bytes.get(at) == Some(&b'.') && is_digit_at(at + 1);
        if has_fraction {
            at = after_digits(bytes, at + 1);
        }
        let mut exponent = Exponent::None;
        if let Some(b'e' | b'E') = bytes.get(at) {
            let (first_digit, sign) = match bytes.get(at + 1) {
                Some(b'-') => (at + 2, Exponent::Negative),
                Some(b'+') => (at + 2, Exponent::Positive),
                Some(_) | None => (at + 1, Exponent::Positive),
            };
            if is_digit_at(first_digit) {
                at = after_digits(bytes, first_digit);
                exponent = sign;
            }
        }
        self.pos = at;
        Ok(match (has_fraction, exponent) {
            (false, Exponent::None) => NumberDigits::Integer { digits },
            // Below 10^308, and the largest binary64 is above it.
            (_, Exponent::None | Exponent::Negative) if digits <= DIGITS_THAT_BINARY64_HOLDS => {
                NumberDigits::SmallFloat
            }
            (_, Exponent::None | Exponent::Negative | Exponent::Positive) => {
                NumberDigits::OtherFloat
            }
        })
    }

    /// The text from `start` to the scanner.
    #[inline]
    fn lexeme_from(&self, start: usize) -> Result<&'a str, StrictJsonError> {
        std::str::from_utf8(&self.bytes[start..self.pos])
            .map_err(|_| self.syntax(SyntaxReason::InvalidNumber))
    }

    /// The value of the float whose text goes from `start` to the scanner.
    fn float_from(&self, start: usize) -> Result<f64, StrictJsonError> {
        match self.lexeme_from(start)?.parse::<f64>() {
            Ok(value) if value.is_finite() => Ok(value),
            Ok(_) => Err(StrictJsonError::NonFiniteFloat { offset: start }),
            Err(_) => Err(self.syntax(SyntaxReason::InvalidNumber)),
        }
    }

    /// Check the next value whole under `rule` and move past it. Gives where it
    /// stands. The value is inside `base_depth` open arrays and objects, and
    /// the first fault in the order of the text is the refusal.
    pub(super) fn skip_value(
        &mut self,
        keys: &mut KeyTracker,
        rule: TextRule,
        base_depth: usize,
    ) -> Result<Range<usize>, StrictJsonError> {
        self.skip_ws();
        let start = self.pos;
        match rule {
            TextRule::Stored => {
                TextCheck::<false>::at(self, keys, |check| check.value(base_depth))?;
            }
            TextRule::UserValue => {
                TextCheck::<true>::at(self, keys, |check| check.value(base_depth))?;
            }
        }
        Ok(start..self.pos)
    }
}

/// If `key` is an ECMAScript canonical array index (`"0"` or `[1-9][0-9]*`
/// with value `< 2^32 - 1`), return `Some(index)`. Pure, zero allocations.
#[inline]
pub(crate) fn is_ecmascript_array_index(key: &str) -> Option<u32> {
    let b = key.as_bytes();
    if b.is_empty() || b.len() > 10 {
        return None;
    }
    if b.len() == 1 {
        return if b[0].is_ascii_digit() {
            Some(u32::from(b[0] - b'0'))
        } else {
            None
        };
    }
    if b[0] == b'0' || !b[0].is_ascii_digit() {
        return None;
    }
    let mut acc: u64 = 0;
    for &ch in b {
        if !ch.is_ascii_digit() {
            return None;
        }
        acc = acc * 10 + u64::from(ch - b'0');
    }
    if acc < u64::from(u32::MAX) {
        Some(acc as u32)
    } else {
        None
    }
}

// --- The check of a text in memory ---

/// The levels of arrays and objects that [`TextCheck`] follows with calls of
/// its own functions. It keeps the open ones below them on the heap, so a text
/// cannot make the call stack grow with its nesting. Engine tuning: the answer
/// is the same with each value.
const LEVELS_ON_THE_CALL_STACK: usize = 24;

const _: () = assert!(
    LEVELS_ON_THE_CALL_STACK < MAX_VALUE_JSON_DEPTH && MAX_VALUE_JSON_DEPTH <= MAX_JSON_DEPTH
);

/// Check `text` under `rule` and give its shape. The shape of a user value is
/// empty: its rule has refused what the shape would tell.
fn read_text(text: &str, rule: TextRule) -> Result<TextShape, StrictJsonError> {
    fn read<const USER_VALUE: bool>(text: &str) -> Result<TextShape, StrictJsonError> {
        let mut keys = KeyTracker::new();
        let mut check =
            TextCheck::<USER_VALUE>::new(StrictScanner::new(text.as_bytes()), &mut keys);
        check.scanner.skip_ws();
        check.value(0)?;
        check.scanner.expect_eof()?;
        Ok(check.shape)
    }
    match (text.is_empty(), rule) {
        (true, _) => Err(StrictJsonError::Empty),
        (false, TextRule::Stored) => read::<false>(text),
        (false, TextRule::UserValue) => read::<true>(text),
    }
}

/// Checks the values of one text, each to its end: under
/// [`TextRule::UserValue`] when `USER_VALUE`, else under [`TextRule::Stored`].
/// The first fault in the order of the text is the refusal.
///
/// It allocates nothing for a value with at most [`LEVELS_ON_THE_CALL_STACK`]
/// levels, at most [`KEYS_LINEAR_THRESHOLD`] keys in an object, no escape in a
/// key and no key that only the engine writes. Such a value needs no
/// [`KeyTracker`].
struct TextCheck<'text, 'keys, const USER_VALUE: bool> {
    scanner: StrictScanner<'text>,
    keys: &'keys mut KeyTracker,
    shape: TextShape,
}

/// What stands after an item of an array or a member of an object.
enum AfterItem {
    /// A comma. The scanner is at the next item.
    Another,
    /// The closing bracket. The scanner is behind it.
    Closed,
}

/// An open array or object of a [`ValueSkip`].
enum OpenValue {
    Array,
    Object(ObjectKeyMark),
}

/// Where a [`ValueSkip`] stopped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SkipStop {
    /// The value is read. The scanner is behind it.
    Ended,
    /// The count of values is used up. The scanner is at the next value inside
    /// the skipped one.
    Paused,
}

/// The skip of one value that can stop before each value inside it and go on
/// later. It holds the open arrays and objects, and the caller holds the
/// scanner. So the call stack does not grow with the depth of the value. After
/// one value it serves the next one, and its list is made once.
#[derive(Default)]
pub(super) struct ValueSkip {
    open: Vec<OpenValue>,
    /// The arrays and objects around the skipped value.
    around: usize,
}

impl ValueSkip {
    pub(super) const fn new(around: usize) -> Self {
        Self {
            open: Vec::new(),
            around,
        }
    }

    /// Makes an ended skip ready for values that have `around` arrays and
    /// objects around them.
    pub(super) fn serve(&mut self, around: usize) {
        debug_assert!(self.open.is_empty(), "the skip before has ended");
        self.around = around;
    }

    /// Goes on from the scanner, which is at a value, and takes one from
    /// `values_left` for each value that it reads. After an error the skip is
    /// over, and `keys` holds nothing of it.
    pub(super) fn advance(
        &mut self,
        scanner: &mut StrictScanner<'_>,
        keys: &mut KeyTracker,
        rule: TextRule,
        values_left: &mut u32,
    ) -> Result<SkipStop, StrictJsonError> {
        match rule {
            TextRule::Stored => {
                TextCheck::<false>::at(scanner, keys, |check| check.go_on(self, values_left))
            }
            TextRule::UserValue => {
                TextCheck::<true>::at(scanner, keys, |check| check.go_on(self, values_left))
            }
        }
    }
}

impl<'text, 'keys, const USER_VALUE: bool> TextCheck<'text, 'keys, USER_VALUE> {
    const MAX_DEPTH: usize = match USER_VALUE {
        true => TextRule::UserValue.max_depth(),
        false => TextRule::Stored.max_depth(),
    };

    fn new(scanner: StrictScanner<'text>, keys: &'keys mut KeyTracker) -> Self {
        Self {
            scanner,
            keys,
            shape: TextShape {
                deepest: 0,
                engine_key: None,
            },
        }
    }

    /// Runs `run` on a check that stands where `scanner` stands, and moves
    /// `scanner` to the place where the check ends.
    fn at<T>(
        scanner: &mut StrictScanner<'text>,
        keys: &'keys mut KeyTracker,
        run: impl FnOnce(&mut Self) -> T,
    ) -> T {
        let mut check = Self::new(StrictScanner::from_pos(scanner.bytes, scanner.pos), keys);
        let outcome = run(&mut check);
        scanner.pos = check.scanner.pos;
        outcome
    }

    /// A check of `text` whose scanner is at the bracket `open`, the first byte
    /// that is no white space.
    fn at_the_bracket(
        text: &'text str,
        open: u8,
        keys: &'keys mut KeyTracker,
    ) -> Result<Self, StrictJsonError> {
        if text.is_empty() {
            return Err(StrictJsonError::Empty);
        }
        let mut scanner = StrictScanner::new(text.as_bytes());
        match scanner.peek_byte() == Some(open) {
            true => Ok(Self::new(scanner, keys)),
            false => Err(scanner.syntax(SyntaxReason::UnexpectedCharacter)),
        }
    }

    /// Check the value at the scanner, which stands inside `around` open arrays
    /// and objects, and move past it. No white space stands before it.
    fn value(&mut self, around: usize) -> Result<(), StrictJsonError> {
        self.value_in_place(around)
    }

    /// [`Self::value`] without a call, for the two loops that read most values.
    #[inline(always)]
    fn value_in_place(&mut self, around: usize) -> Result<(), StrictJsonError> {
        match self.scanner.byte() {
            Some(b'"') => self.scanner.string(),
            Some(b'{') => self.object(around),
            Some(b'[') => self.array(around),
            Some(b'-' | b'0'..=b'9') => self.scanner.skip_number(),
            Some(b't') => self.scanner.word(b"true"),
            Some(b'f') => self.scanner.word(b"false"),
            Some(b'n') => self.scanner.word(b"null"),
            Some(_) | None => Err(self.scanner.no_value()),
        }
    }

    /// Move past the bracket that opens an array or object inside `around`
    /// others, and past the white space behind it. Gives the new depth.
    #[inline(always)]
    fn open(&mut self, around: usize) -> Result<usize, StrictJsonError> {
        let depth = around + 1;
        if depth > Self::MAX_DEPTH {
            return Err(StrictJsonError::TooDeep {
                limit: Self::MAX_DEPTH,
            });
        }
        if !USER_VALUE {
            self.shape.deepest = self.shape.deepest.max(depth);
        }
        self.scanner.pos += 1;
        self.scanner.skip_ws();
        Ok(depth)
    }

    /// Move past what stands behind an item: a comma and the white space after
    /// it, or the bracket `close`.
    #[inline(always)]
    fn after_item(&mut self, close: u8) -> Result<AfterItem, StrictJsonError> {
        self.scanner.skip_ws();
        match self.scanner.byte() {
            Some(b',') => {
                self.scanner.pos += 1;
                self.scanner.skip_ws();
                Ok(AfterItem::Another)
            }
            Some(byte) if byte == close => {
                self.scanner.pos += 1;
                Ok(AfterItem::Closed)
            }
            Some(_) | None => Err(self.scanner.unexpected()),
        }
    }

    /// Move past the colon after a key and the white space around it.
    #[inline(always)]
    fn colon(&mut self) -> Result<(), StrictJsonError> {
        if !self.scanner.consume_byte(b':') {
            return Err(self.scanner.unexpected());
        }
        self.scanner.skip_ws();
        Ok(())
    }

    fn array(&mut self, around: usize) -> Result<(), StrictJsonError> {
        if around >= LEVELS_ON_THE_CALL_STACK {
            return self.value_on_the_heap(around);
        }
        let depth = self.open(around)?;
        if self.scanner.byte() == Some(b']') {
            self.scanner.pos += 1;
            return Ok(());
        }
        loop {
            self.value_in_place(depth)?;
            match self.after_item(b']')? {
                AfterItem::Another => {}
                AfterItem::Closed => return Ok(()),
            }
        }
    }

    fn object(&mut self, around: usize) -> Result<(), StrictJsonError> {
        if around >= LEVELS_ON_THE_CALL_STACK {
            return self.value_on_the_heap(around);
        }
        let depth = self.open(around)?;
        if self.scanner.byte() == Some(b'}') {
            self.scanner.pos += 1;
            return Ok(());
        }
        let text = self.scanner.bytes;
        let mut keys = FewKeys::new();
        loop {
            let quote = self.scanner.pos;
            let Some(key) = self.scanner.plain_key()? else {
                self.scanner.pos = quote;
                return self.object_in_the_tracker(depth, &keys);
            };
            if text[key.start] == b'_' {
                self.look_for_an_engine_key(quote, key.span())?;
            }
            match keys.add(&key, text) {
                KeyAdded::New => {}
                KeyAdded::Repeated => return Err(StrictJsonError::DuplicateKey { offset: quote }),
                KeyAdded::NoRoom => {
                    self.scanner.pos = quote;
                    return self.object_in_the_tracker(depth, &keys);
                }
            }
            self.colon()?;
            self.value_in_place(depth)?;
            match self.after_item(b'}')? {
                AfterItem::Another => {}
                AfterItem::Closed => return Ok(()),
            }
        }
    }

    /// The rest of an object from the key at the scanner on, with its keys in
    /// the [`KeyTracker`]: `before` has no room for that key, or the key has an
    /// escape.
    #[cold]
    #[inline(never)]
    fn object_in_the_tracker(
        &mut self,
        depth: usize,
        before: &FewKeys,
    ) -> Result<(), StrictJsonError> {
        let mut mark = self.keys.enter();
        for span in before.spans(self.scanner.bytes) {
            let is_new = self.keys.insert(&mut mark, self.scanner.bytes, span);
            debug_assert!(is_new, "the keys of the list differ");
        }
        let outcome = self.members_in_the_tracker(depth, &mut mark);
        self.keys.exit(mark);
        outcome
    }

    fn members_in_the_tracker(
        &mut self,
        depth: usize,
        mark: &mut ObjectKeyMark,
    ) -> Result<(), StrictJsonError> {
        loop {
            self.key_in_the_tracker(mark)?;
            self.colon()?;
            self.value(depth)?;
            match self.after_item(b'}')? {
                AfterItem::Another => {}
                AfterItem::Closed => return Ok(()),
            }
        }
    }

    /// Check the key at the scanner against the keys of its object in the
    /// [`KeyTracker`], and move past it.
    fn key_in_the_tracker(&mut self, mark: &mut ObjectKeyMark) -> Result<KeySpan, StrictJsonError> {
        let quote = self.scanner.pos;
        let span = self.scanner.scan_key_span(&mut self.keys.arena)?;
        self.look_for_an_engine_key(quote, span)?;
        match self.keys.insert(mark, self.scanner.bytes, span) {
            true => Ok(span),
            false => Err(StrictJsonError::DuplicateKey { offset: quote }),
        }
    }

    /// Refuse the key `span`, whose quote is at `quote`, or note it in the
    /// shape, when only the engine writes it.
    #[cold]
    #[inline(never)]
    fn look_for_an_engine_key(
        &mut self,
        quote: usize,
        span: KeySpan,
    ) -> Result<(), StrictJsonError> {
        let key = self.keys.span_str(self.scanner.bytes, span);
        if !is_engine_key(key) {
            return Ok(());
        }
        if USER_VALUE {
            return Err(StrictJsonError::EngineKey { offset: quote });
        }
        if self.shape.engine_key.is_none() {
            self.shape.engine_key = Some(EngineKeyFound {
                key: key.to_owned(),
                deepest_before: self.shape.deepest,
            });
        }
        Ok(())
    }

    /// [`Self::value`] of an array or object below the levels of the call
    /// stack: a skip that goes on to its end.
    #[cold]
    #[inline(never)]
    fn value_on_the_heap(&mut self, around: usize) -> Result<(), StrictJsonError> {
        let mut skip = ValueSkip::new(around);
        loop {
            // A text has fewer values than bytes, so one count is enough for
            // each text below 4 GiB.
            let mut values_left = u32::MAX;
            match self.go_on(&mut skip, &mut values_left)? {
                SkipStop::Ended => return Ok(()),
                SkipStop::Paused => {}
            }
        }
    }

    /// [`ValueSkip::advance`].
    fn go_on(
        &mut self,
        skip: &mut ValueSkip,
        values_left: &mut u32,
    ) -> Result<SkipStop, StrictJsonError> {
        let stop = self.read_values(skip, values_left);
        if stop.is_err() {
            for value in skip.open.drain(..).rev() {
                match value {
                    OpenValue::Array => {}
                    OpenValue::Object(mark) => self.keys.exit(mark),
                }
            }
        }
        stop
    }

    fn read_values(
        &mut self,
        skip: &mut ValueSkip,
        values_left: &mut u32,
    ) -> Result<SkipStop, StrictJsonError> {
        let ValueSkip { open, around } = skip;
        while *values_left > 0 {
            *values_left -= 1;
            match self.scanner.byte() {
                Some(b'[') => {
                    self.open(*around + open.len())?;
                    if self.scanner.byte() != Some(b']') {
                        open.push(OpenValue::Array);
                        continue;
                    }
                    self.scanner.pos += 1;
                }
                Some(b'{') => {
                    self.open(*around + open.len())?;
                    if self.scanner.byte() != Some(b'}') {
                        let mut mark = self.keys.enter();
                        let first_key = self.key_in_the_tracker(&mut mark);
                        open.push(OpenValue::Object(mark));
                        first_key?;
                        self.colon()?;
                        continue;
                    }
                    self.scanner.pos += 1;
                }
                // Neither an array nor an object, so it calls no reader of one.
                Some(_) | None => self.value(*around)?,
            }
            // A value has ended. Go on in the one that holds it.
            loop {
                match open.last_mut() {
                    None => return Ok(SkipStop::Ended),
                    Some(OpenValue::Array) => match self.after_item(b']')? {
                        AfterItem::Another => break,
                        AfterItem::Closed => {
                            let _array = open.pop();
                        }
                    },
                    Some(OpenValue::Object(mark)) => match self.after_item(b'}')? {
                        AfterItem::Another => {
                            let _key = self.key_in_the_tracker(mark)?;
                            self.colon()?;
                            break;
                        }
                        AfterItem::Closed => {
                            self.keys.exit(*mark);
                            let _object = open.pop();
                        }
                    },
                }
            }
        }
        Ok(SkipStop::Paused)
    }

    /// The members of the object at the scanner: each key without its escapes,
    /// and where its value stands. Moves past the object.
    fn members(&mut self) -> Result<Vec<(String, Range<usize>)>, StrictJsonError> {
        let mut members = Vec::new();
        let depth = self.open(0)?;
        if self.scanner.consume_byte(b'}') {
            return Ok(members);
        }
        let mut mark = self.keys.enter();
        loop {
            let span = self.key_in_the_tracker(&mut mark)?;
            let key = self.keys.span_str(self.scanner.bytes, span).to_owned();
            self.colon()?;
            let start = self.scanner.pos;
            self.value(depth)?;
            members.push((key, start..self.scanner.pos));
            match self.after_item(b'}')? {
                AfterItem::Another => {}
                AfterItem::Closed => {
                    self.keys.exit(mark);
                    return Ok(members);
                }
            }
        }
    }

    /// Where the items of the array at the scanner stand. Moves past the array.
    fn items(&mut self) -> Result<Vec<Range<usize>>, StrictJsonError> {
        let mut items = Vec::new();
        let depth = self.open(0)?;
        if self.scanner.consume_byte(b']') {
            return Ok(items);
        }
        loop {
            let start = self.scanner.pos;
            self.value(depth)?;
            items.push(start..self.scanner.pos);
            match self.after_item(b']')? {
                AfterItem::Another => {}
                AfterItem::Closed => return Ok(items),
            }
        }
    }
}

/// An object key that stands in the text without an escape.
struct PlainKey {
    start: usize,
    length: usize,
    /// [`key_tag`] of the key.
    tag: u64,
}

impl PlainKey {
    const fn span(&self) -> KeySpan {
        KeySpan::Input {
            start: self.start,
            len: self.length,
        }
    }
}

/// Whether [`FewKeys`] took a key.
enum KeyAdded {
    New,
    /// The object has an equal key before it.
    Repeated,
    /// No equal key stands before it, and the list is full.
    NoRoom,
}

/// The keys of one object with at most [`KEYS_LINEAR_THRESHOLD`] keys, none
/// with an escape. Each stands in the text up to its closing quote, so its
/// start tells it.
struct FewKeys {
    tags: [u64; KEYS_LINEAR_THRESHOLD],
    starts: [usize; KEYS_LINEAR_THRESHOLD],
    count: usize,
}

impl FewKeys {
    const fn new() -> Self {
        Self {
            tags: [0; KEYS_LINEAR_THRESHOLD],
            starts: [0; KEYS_LINEAR_THRESHOLD],
            count: 0,
        }
    }

    #[inline(always)]
    fn add(&mut self, key: &PlainKey, text: &[u8]) -> KeyAdded {
        for (tag, start) in self.tags.iter().zip(&self.starts).take(self.count) {
            if *tag == key.tag && Self::is_equal(*start, key, text) {
                return KeyAdded::Repeated;
            }
        }
        if self.count == KEYS_LINEAR_THRESHOLD {
            return KeyAdded::NoRoom;
        }
        self.tags[self.count] = key.tag;
        self.starts[self.count] = key.start;
        self.count += 1;
        KeyAdded::New
    }

    /// Whether the key that starts at `start` is `key`: it has the same bytes
    /// up to and with the closing quote.
    #[cold]
    fn is_equal(start: usize, key: &PlainKey, text: &[u8]) -> bool {
        text[start..].starts_with(&text[key.start..=key.start + key.length])
    }

    /// The keys, in the order of the text.
    fn spans<'keys>(&'keys self, text: &'keys [u8]) -> impl Iterator<Item = KeySpan> + 'keys {
        self.starts[..self.count]
            .iter()
            .map(|start| KeySpan::Input {
                start: *start,
                len: end_of_plain_bytes(&text[*start..])
                    .expect("a key of the list was read to its closing quote"),
            })
    }
}

// --- Shared number grammar validator (also called by `strict.rs` and `exact_number.rs`) ---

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
    pub integer: &'text str,
    /// The digits after the decimal point.
    pub fraction: Option<&'text str>,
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

// --- Streaming `std::io::Read` checker (bounded memory, KeyTracker) ---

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
    let outcome = read_stream(&mut source, rule);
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

struct StreamSource<R: std::io::Read> {
    reader: R,
    /// The first `length` bytes are text. The rest is room for the next read,
    /// which needs no new zeros.
    held: Vec<u8>,
    length: usize,
    base: usize,
    cursor: usize,
    pinned: Option<usize>,
    checked: usize,
    not_utf8_at: Option<usize>,
    ended: bool,
    failure: Option<std::io::Error>,
    total: usize,
}

impl<R: std::io::Read> StreamSource<R> {
    fn new(reader: R) -> Self {
        Self {
            reader,
            held: Vec::new(),
            length: 0,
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

    fn is_empty(&self) -> bool {
        self.total == 0
    }

    fn take_failure(&mut self) -> Option<std::io::Error> {
        self.failure.take()
    }

    fn not_utf8_at(&self) -> Option<usize> {
        self.not_utf8_at
    }

    fn read_to_end(&mut self) {
        loop {
            self.cursor = self.length;
            if !self.fill() {
                break;
            }
        }
        if self.ended && self.not_utf8_at.is_none() && self.checked < self.length {
            self.not_utf8_at = Some(self.base + self.checked);
        }
    }

    fn drop_passed_bytes(&mut self) {
        let keep_from = [Some(self.cursor), self.pinned, Some(self.checked)]
            .into_iter()
            .flatten()
            .min()
            .unwrap_or(0);
        if keep_from == 0 {
            return;
        }
        self.held.copy_within(keep_from..self.length, 0);
        self.length -= keep_from;
        self.base += keep_from;
        self.cursor -= keep_from;
        self.checked -= keep_from;
        self.pinned = self.pinned.map(|index| index - keep_from);
    }

    fn fill(&mut self) -> bool {
        if self.ended || self.failure.is_some() {
            return false;
        }
        self.drop_passed_bytes();
        let room = self.length..self.length + STREAM_READ_BYTES;
        if self.held.len() < room.end {
            self.held.resize(room.end, 0);
        }
        let read = loop {
            match self.reader.read(&mut self.held[room.clone()]) {
                Ok(count) => break count,
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
                Err(error) => {
                    self.failure = Some(error);
                    return false;
                }
            }
        };
        self.length += read;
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

    fn check_utf8(&mut self) {
        if self.not_utf8_at.is_some() {
            self.checked = self.length;
            return;
        }
        match std::str::from_utf8(&self.held[self.checked..self.length]) {
            Ok(_text) => self.checked = self.length,
            Err(error) => {
                self.checked += error.valid_up_to();
                if error.error_len().is_some() {
                    self.not_utf8_at = Some(self.base + self.checked);
                    self.checked = self.length;
                }
            }
        }
    }

    #[inline]
    fn peek_at(&mut self, ahead: usize) -> Option<u8> {
        while self.cursor + ahead >= self.length {
            if !self.fill() {
                return None;
            }
        }
        Some(self.held[self.cursor + ahead])
    }

    #[inline]
    fn advance(&mut self, count: usize) {
        self.cursor += count;
    }

    #[inline]
    fn position(&self) -> usize {
        self.base + self.cursor
    }

    #[inline]
    fn pin(&mut self) {
        self.pinned = Some(self.cursor);
    }

    #[inline]
    fn pinned_text(&self) -> &[u8] {
        match self.pinned {
            Some(start) => &self.held[start..self.cursor],
            None => &[],
        }
    }

    #[inline]
    fn unpin(&mut self) {
        self.pinned = None;
    }
}

struct StreamReader<'a, R: std::io::Read> {
    source: &'a mut StreamSource<R>,
    rule: TextRule,
    keys: KeyTracker,
    deepest: usize,
    engine_key: Option<EngineKeyFound>,
}

impl<R: std::io::Read> StreamReader<'_, R> {
    #[inline]
    fn peek(&mut self) -> Option<u8> {
        self.source.peek_at(0)
    }

    #[inline]
    fn syntax(&self, reason: SyntaxReason) -> StrictJsonError {
        StrictJsonError::Syntax {
            offset: self.source.position(),
            reason,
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
            self.source.advance(1);
        }
    }

    fn literal(&mut self, literal: &[u8]) -> Result<(), StrictJsonError> {
        if self.rest_starts_with(literal) {
            self.source.advance(literal.len());
            Ok(())
        } else {
            Err(self.syntax(SyntaxReason::UnexpectedCharacter))
        }
    }

    /// Scan a string over the bytes that the stream holds. If `out` is `Some`,
    /// appends unescaped bytes to it.
    fn scan_string(&mut self, mut out: Option<&mut Vec<u8>>) -> Result<(), StrictJsonError> {
        let string_start = self.source.position();
        match self.peek() {
            Some(b'"') => self.source.advance(1),
            None => return Err(self.syntax(SyntaxReason::UnexpectedEnd)),
            Some(_) => return Err(self.syntax(SyntaxReason::UnexpectedCharacter)),
        }
        let mut ch_buf = [0u8; 4];
        loop {
            if self.source.cursor >= self.source.length && !self.source.fill() {
                return Err(self.syntax(SyntaxReason::UnexpectedEnd));
            }
            let rest = &self.source.held[self.source.cursor..self.source.length];
            let Some(length) = end_of_plain_bytes(rest) else {
                if let Some(buf) = out.as_deref_mut() {
                    buf.extend_from_slice(rest);
                }
                let n = rest.len();
                self.source.advance(n);
                continue;
            };
            let after = rest[length];
            if !matches!(after, b'"' | b'\\') {
                self.source.advance(length);
                return Err(self.syntax(SyntaxReason::ControlCharacterInString));
            }
            if let Some(buf) = out.as_deref_mut() {
                buf.extend_from_slice(&rest[..length]);
            }
            self.source.advance(length + 1);
            if after == b'"' {
                return Ok(());
            }
            let ch = self.escape(string_start)?;
            if let Some(buf) = out.as_deref_mut() {
                buf.extend_from_slice(ch.encode_utf8(&mut ch_buf).as_bytes());
            }
        }
    }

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
        self.source.advance(1);
        match simple {
            Some(character) => Ok(character),
            None => self.unicode_escape(string_start),
        }
    }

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
                self.source.advance(2);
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
            value = (value << 4) | u16::try_from(digit).unwrap_or(0);
        }
        self.source.advance(4);
        Ok(value)
    }

    fn digits(&mut self) {
        while let Some(b'0'..=b'9') = self.peek() {
            self.source.advance(1);
        }
    }

    fn number(&mut self) -> Result<(), StrictJsonError> {
        self.source.pin();
        let outcome = self.number_pinned();
        self.source.unpin();
        outcome
    }

    fn number_pinned(&mut self) -> Result<(), StrictJsonError> {
        let start = self.source.position();
        if self.peek() == Some(b'-') {
            self.source.advance(1);
        }
        match self.peek() {
            Some(b'0') => self.source.advance(1),
            Some(b'1'..=b'9') => self.digits(),
            None => return Err(self.syntax(SyntaxReason::UnexpectedEnd)),
            Some(_) => return Err(self.syntax(SyntaxReason::InvalidNumber)),
        }
        if self.peek() == Some(b'.') && matches!(self.source.peek_at(1), Some(b'0'..=b'9')) {
            self.source.advance(1);
            self.digits();
        }
        if let Some(b'e' | b'E') = self.peek() {
            let sign_length = usize::from(matches!(self.source.peek_at(1), Some(b'+' | b'-')));
            if matches!(self.source.peek_at(1 + sign_length), Some(b'0'..=b'9')) {
                self.source.advance(1 + sign_length);
                self.digits();
            }
        }
        let literal = std::str::from_utf8(self.source.pinned_text())
            .map_err(|_| self.syntax(SyntaxReason::InvalidNumber))?;
        match check_number_token(literal) {
            Ok(_kind) => Ok(()),
            Err(NumberTokenRefused::IntegerTooLong) => {
                Err(StrictJsonError::IntegerTooLong { offset: start })
            }
            Err(NumberTokenRefused::NonFiniteFloat) => {
                Err(StrictJsonError::NonFiniteFloat { offset: start })
            }
            Err(NumberTokenRefused::NotANumber) => Err(self.syntax(SyntaxReason::InvalidNumber)),
        }
    }
}

fn read_stream<R: std::io::Read>(
    source: &mut StreamSource<R>,
    rule: TextRule,
) -> Result<TextShape, StrictJsonError> {
    enum Frame {
        Array {
            need_comma: bool,
        },
        Object {
            mark: ObjectKeyMark,
            need_comma: bool,
        },
    }

    let mut reader = StreamReader {
        source,
        rule,
        keys: KeyTracker::new(),
        deepest: 0,
        engine_key: None,
    };
    let mut stack: Vec<Frame> = Vec::new();
    let max_depth = rule.max_depth();

    reader.skip_whitespace();
    loop {
        match reader.peek() {
            None => return Err(reader.syntax(SyntaxReason::UnexpectedEnd)),
            Some(b'{') => {
                let next_depth = stack.len() + 1;
                if next_depth > max_depth {
                    return Err(StrictJsonError::TooDeep { limit: max_depth });
                }
                reader.deepest = reader.deepest.max(next_depth);
                reader.source.advance(1);
                let mark = reader.keys.enter();
                stack.push(Frame::Object {
                    mark,
                    need_comma: false,
                });
            }
            Some(b'[') => {
                let next_depth = stack.len() + 1;
                if next_depth > max_depth {
                    return Err(StrictJsonError::TooDeep { limit: max_depth });
                }
                reader.deepest = reader.deepest.max(next_depth);
                reader.source.advance(1);
                stack.push(Frame::Array { need_comma: false });
            }
            Some(b'"') => reader.scan_string(None)?,
            Some(b't') => reader.literal(b"true")?,
            Some(b'f') => reader.literal(b"false")?,
            Some(b'n') => reader.literal(b"null")?,
            Some(b'N') if reader.rest_starts_with(b"NaN") => {
                return Err(StrictJsonError::NonStandardConstant {
                    offset: reader.source.position(),
                    constant: JsonConstant::Nan,
                });
            }
            Some(b'I') if reader.rest_starts_with(b"Infinity") => {
                return Err(StrictJsonError::NonStandardConstant {
                    offset: reader.source.position(),
                    constant: JsonConstant::Infinity,
                });
            }
            Some(b'-') if reader.rest_starts_with(b"-Infinity") => {
                return Err(StrictJsonError::NonStandardConstant {
                    offset: reader.source.position(),
                    constant: JsonConstant::NegativeInfinity,
                });
            }
            Some(b'-' | b'0'..=b'9') => reader.number()?,
            Some(_) => return Err(reader.syntax(SyntaxReason::UnexpectedCharacter)),
        }

        loop {
            match stack.last_mut() {
                None => {
                    reader.skip_whitespace();
                    return match reader.peek().is_none() {
                        true => Ok(TextShape {
                            deepest: reader.deepest,
                            engine_key: reader.engine_key,
                        }),
                        false => Err(reader.syntax(SyntaxReason::TrailingData)),
                    };
                }
                Some(Frame::Array { need_comma }) => {
                    reader.skip_whitespace();
                    if *need_comma {
                        match reader.peek() {
                            Some(b',') => {
                                reader.source.advance(1);
                                reader.skip_whitespace();
                                break;
                            }
                            Some(b']') => {
                                reader.source.advance(1);
                                let _ = stack.pop();
                                continue;
                            }
                            None => return Err(reader.syntax(SyntaxReason::UnexpectedEnd)),
                            Some(_) => {
                                return Err(reader.syntax(SyntaxReason::UnexpectedCharacter));
                            }
                        }
                    }
                    if reader.peek() == Some(b']') {
                        reader.source.advance(1);
                        let _ = stack.pop();
                        continue;
                    }
                    *need_comma = true;
                    break;
                }
                Some(Frame::Object { mark, need_comma }) => {
                    reader.skip_whitespace();
                    if *need_comma {
                        match reader.peek() {
                            Some(b',') => {
                                reader.source.advance(1);
                                reader.skip_whitespace();
                            }
                            Some(b'}') => {
                                reader.source.advance(1);
                                if let Some(Frame::Object { mark, .. }) = stack.pop() {
                                    reader.keys.exit(mark);
                                }
                                continue;
                            }
                            None => return Err(reader.syntax(SyntaxReason::UnexpectedEnd)),
                            Some(_) => {
                                return Err(reader.syntax(SyntaxReason::UnexpectedCharacter));
                            }
                        }
                    } else if reader.peek() == Some(b'}') {
                        reader.source.advance(1);
                        if let Some(Frame::Object { mark, .. }) = stack.pop() {
                            reader.keys.exit(mark);
                        }
                        continue;
                    } else {
                        *need_comma = true;
                    }

                    let key_offset = reader.source.position();
                    match reader.peek() {
                        Some(b'"') => {}
                        None => return Err(reader.syntax(SyntaxReason::UnexpectedEnd)),
                        Some(_) => return Err(reader.syntax(SyntaxReason::UnexpectedCharacter)),
                    }
                    let arena_start = reader.keys.arena.len();
                    let mut tmp = std::mem::take(&mut reader.keys.arena);
                    let scan_res = reader.scan_string(Some(&mut tmp));
                    reader.keys.arena = tmp;
                    scan_res?;
                    let key_len = reader.keys.arena.len() - arena_start;
                    let key_str =
                        std::str::from_utf8(&reader.keys.arena[arena_start..arena_start + key_len])
                            .map_err(|_| StrictJsonError::Syntax {
                                offset: key_offset,
                                reason: SyntaxReason::InvalidEscape,
                            })?;
                    let engine_written = is_engine_key(key_str);
                    if reader.rule == TextRule::UserValue && engine_written {
                        return Err(StrictJsonError::EngineKey { offset: key_offset });
                    }
                    if engine_written && reader.engine_key.is_none() {
                        reader.engine_key = Some(EngineKeyFound {
                            key: key_str.to_owned(),
                            deepest_before: reader.deepest,
                        });
                    }
                    let span = KeySpan::Arena {
                        start: arena_start,
                        len: key_len,
                    };
                    if !reader.keys.insert(mark, &[], span) {
                        return Err(StrictJsonError::DuplicateKey { offset: key_offset });
                    }
                    reader.skip_whitespace();
                    match reader.peek() {
                        Some(b':') => {
                            reader.source.advance(1);
                            reader.skip_whitespace();
                            break;
                        }
                        None => return Err(reader.syntax(SyntaxReason::UnexpectedEnd)),
                        Some(_) => return Err(reader.syntax(SyntaxReason::UnexpectedCharacter)),
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Simple recursive reference oracle (the original textbook strict reader)
    /// used strictly to prove identical accept/refuse sets, `TextShape`, and
    /// left-to-right first-fault error offsets across randomized and edge-case
    /// inputs.
    mod oracle {
        use std::collections::HashSet;
        use std::ops::Range;

        use super::super::super::user_value::is_engine_key;
        use super::{
            check_number_token, EngineKeyFound, JsonConstant, NumberTokenRefused, StrictJsonError,
            SyntaxReason, TextRule, TextShape,
        };

        pub(super) fn read_text(text: &str, rule: TextRule) -> Result<TextShape, StrictJsonError> {
            if text.is_empty() {
                return Err(StrictJsonError::Empty);
            }
            let mut reader = OracleReader {
                bytes: text.as_bytes(),
                pos: 0,
                rule,
                deepest: 0,
                engine_key: None,
                members: None,
                array_items: None,
            };
            reader.skip_whitespace();
            reader.value(0)?;
            reader.skip_whitespace();
            if reader.peek().is_none() {
                Ok(TextShape {
                    deepest: reader.deepest,
                    engine_key: reader.engine_key,
                })
            } else {
                Err(reader.syntax(SyntaxReason::TrailingData))
            }
        }

        pub(super) fn check_bytes_with(
            payload: &[u8],
            rule: TextRule,
        ) -> Result<(), StrictJsonError> {
            if payload.is_empty() {
                return Err(StrictJsonError::Empty);
            }
            let text = std::str::from_utf8(payload).map_err(|error| StrictJsonError::NotUtf8 {
                offset: error.valid_up_to(),
            })?;
            read_text(text, rule).map(|_| ())
        }

        pub(super) fn object_member_ranges(
            text: &str,
        ) -> Result<Vec<(String, Range<usize>)>, StrictJsonError> {
            if text.is_empty() {
                return Err(StrictJsonError::Empty);
            }
            let mut reader = OracleReader {
                bytes: text.as_bytes(),
                pos: 0,
                rule: TextRule::Stored,
                deepest: 0,
                engine_key: None,
                members: Some(Vec::new()),
                array_items: None,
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
            Ok(reader
                .members
                .unwrap_or_default()
                .into_iter()
                .map(|(k, s, e)| (k, s..e))
                .collect())
        }

        pub(super) fn array_item_ranges(text: &str) -> Result<Vec<Range<usize>>, StrictJsonError> {
            if text.is_empty() {
                return Err(StrictJsonError::Empty);
            }
            let mut reader = OracleReader {
                bytes: text.as_bytes(),
                pos: 0,
                rule: TextRule::Stored,
                deepest: 0,
                engine_key: None,
                members: None,
                array_items: Some(Vec::new()),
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
            Ok(reader
                .array_items
                .unwrap_or_default()
                .into_iter()
                .map(|(s, e)| s..e)
                .collect())
        }

        struct OracleReader<'a> {
            bytes: &'a [u8],
            pos: usize,
            rule: TextRule,
            deepest: usize,
            engine_key: Option<EngineKeyFound>,
            members: Option<Vec<(String, usize, usize)>>,
            array_items: Option<Vec<(usize, usize)>>,
        }

        impl OracleReader<'_> {
            fn peek_at(&self, ahead: usize) -> Option<u8> {
                self.bytes.get(self.pos + ahead).copied()
            }

            fn peek(&self) -> Option<u8> {
                self.peek_at(0)
            }

            fn syntax(&self, reason: SyntaxReason) -> StrictJsonError {
                StrictJsonError::Syntax {
                    offset: self.pos,
                    reason,
                }
            }

            fn rest_starts_with(&self, literal: &[u8]) -> bool {
                self.bytes[self.pos..].starts_with(literal)
            }

            fn skip_whitespace(&mut self) {
                while let Some(b' ' | b'\t' | b'\n' | b'\r') = self.peek() {
                    self.pos += 1;
                }
            }

            fn value(&mut self, depth: usize) -> Result<(), StrictJsonError> {
                match self.peek() {
                    None => Err(self.syntax(SyntaxReason::UnexpectedEnd)),
                    Some(b'{') => self.object(depth + 1),
                    Some(b'[') => self.array(depth + 1),
                    Some(b'"') => self.string(None),
                    Some(b't') => self.literal(b"true"),
                    Some(b'f') => self.literal(b"false"),
                    Some(b'n') => self.literal(b"null"),
                    Some(b'N') if self.rest_starts_with(b"NaN") => {
                        Err(StrictJsonError::NonStandardConstant {
                            offset: self.pos,
                            constant: JsonConstant::Nan,
                        })
                    }
                    Some(b'I') if self.rest_starts_with(b"Infinity") => {
                        Err(StrictJsonError::NonStandardConstant {
                            offset: self.pos,
                            constant: JsonConstant::Infinity,
                        })
                    }
                    Some(b'-') if self.rest_starts_with(b"-Infinity") => {
                        Err(StrictJsonError::NonStandardConstant {
                            offset: self.pos,
                            constant: JsonConstant::NegativeInfinity,
                        })
                    }
                    Some(b'-' | b'0'..=b'9') => self.number(),
                    Some(_) => Err(self.syntax(SyntaxReason::UnexpectedCharacter)),
                }
            }

            fn literal(&mut self, lit: &[u8]) -> Result<(), StrictJsonError> {
                if self.rest_starts_with(lit) {
                    self.pos += lit.len();
                    Ok(())
                } else {
                    Err(self.syntax(SyntaxReason::UnexpectedCharacter))
                }
            }

            fn object(&mut self, depth: usize) -> Result<(), StrictJsonError> {
                if depth > self.rule.max_depth() {
                    return Err(StrictJsonError::TooDeep {
                        limit: self.rule.max_depth(),
                    });
                }
                self.deepest = self.deepest.max(depth);
                self.pos += 1;
                self.skip_whitespace();
                if self.peek() == Some(b'}') {
                    self.pos += 1;
                    return Ok(());
                }
                let mut keys: HashSet<String> = HashSet::new();
                loop {
                    let key_offset = self.pos;
                    match self.peek() {
                        Some(b'"') => {}
                        None => return Err(self.syntax(SyntaxReason::UnexpectedEnd)),
                        Some(_) => return Err(self.syntax(SyntaxReason::UnexpectedCharacter)),
                    }
                    let mut buf = Vec::new();
                    self.string(Some(&mut buf))?;
                    let key = String::from_utf8(buf).map_err(|_| StrictJsonError::Syntax {
                        offset: key_offset,
                        reason: SyntaxReason::InvalidEscape,
                    })?;
                    let recorded_key = if depth == 1 && self.members.is_some() {
                        Some(key.clone())
                    } else {
                        None
                    };
                    let engine_written = is_engine_key(&key);
                    if self.rule == TextRule::UserValue && engine_written {
                        return Err(StrictJsonError::EngineKey { offset: key_offset });
                    }
                    if engine_written && self.engine_key.is_none() {
                        self.engine_key = Some(EngineKeyFound {
                            key: key.clone(),
                            deepest_before: self.deepest,
                        });
                    }
                    if !keys.insert(key) {
                        return Err(StrictJsonError::DuplicateKey { offset: key_offset });
                    }
                    self.skip_whitespace();
                    match self.peek() {
                        Some(b':') => self.pos += 1,
                        None => return Err(self.syntax(SyntaxReason::UnexpectedEnd)),
                        Some(_) => return Err(self.syntax(SyntaxReason::UnexpectedCharacter)),
                    }
                    self.skip_whitespace();
                    let value_start = self.pos;
                    self.value(depth)?;
                    let value_end = self.pos;
                    if let (Some(key), Some(members)) = (recorded_key, self.members.as_mut()) {
                        members.push((key, value_start, value_end));
                    }
                    self.skip_whitespace();
                    match self.peek() {
                        Some(b',') => {
                            self.pos += 1;
                            self.skip_whitespace();
                        }
                        Some(b'}') => {
                            self.pos += 1;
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
                self.pos += 1;
                self.skip_whitespace();
                if self.peek() == Some(b']') {
                    self.pos += 1;
                    return Ok(());
                }
                loop {
                    let item_start = self.pos;
                    self.value(depth)?;
                    let item_end = self.pos;
                    if depth == 1 {
                        if let Some(items) = self.array_items.as_mut() {
                            items.push((item_start, item_end));
                        }
                    }
                    self.skip_whitespace();
                    match self.peek() {
                        Some(b',') => {
                            self.pos += 1;
                            self.skip_whitespace();
                        }
                        Some(b']') => {
                            self.pos += 1;
                            return Ok(());
                        }
                        None => return Err(self.syntax(SyntaxReason::UnexpectedEnd)),
                        Some(_) => return Err(self.syntax(SyntaxReason::UnexpectedCharacter)),
                    }
                }
            }

            fn string(&mut self, mut out: Option<&mut Vec<u8>>) -> Result<(), StrictJsonError> {
                let start = self.pos;
                self.pos += 1;
                let mut ch_buf = [0u8; 4];
                loop {
                    match self.peek() {
                        None => return Err(self.syntax(SyntaxReason::UnexpectedEnd)),
                        Some(b'"') => {
                            self.pos += 1;
                            return Ok(());
                        }
                        Some(b'\\') => {
                            self.pos += 1;
                            let ch = self.escape(start)?;
                            if let Some(buf) = out.as_deref_mut() {
                                buf.extend_from_slice(ch.encode_utf8(&mut ch_buf).as_bytes());
                            }
                        }
                        Some(b) if b < 0x20 => {
                            return Err(self.syntax(SyntaxReason::ControlCharacterInString));
                        }
                        Some(b) => {
                            if let Some(buf) = out.as_deref_mut() {
                                buf.push(b);
                            }
                            self.pos += 1;
                        }
                    }
                }
            }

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
                self.pos += 1;
                match simple {
                    Some(ch) => Ok(ch),
                    None => self.unicode_escape(string_start),
                }
            }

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
                        self.pos += 2;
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
                        .peek_at(ahead)
                        .and_then(|byte| char::from(byte).to_digit(16))
                        .ok_or_else(|| self.syntax(SyntaxReason::InvalidEscape))?;
                    value = (value << 4) | u16::try_from(digit).unwrap_or(0);
                }
                self.pos += 4;
                Ok(value)
            }

            fn digits(&mut self) {
                while let Some(b'0'..=b'9') = self.peek() {
                    self.pos += 1;
                }
            }

            fn number(&mut self) -> Result<(), StrictJsonError> {
                let start = self.pos;
                if self.peek() == Some(b'-') {
                    self.pos += 1;
                }
                match self.peek() {
                    Some(b'0') => self.pos += 1,
                    Some(b'1'..=b'9') => self.digits(),
                    None => return Err(self.syntax(SyntaxReason::UnexpectedEnd)),
                    Some(_) => return Err(self.syntax(SyntaxReason::InvalidNumber)),
                }
                if self.peek() == Some(b'.') && matches!(self.peek_at(1), Some(b'0'..=b'9')) {
                    self.pos += 1;
                    self.digits();
                }
                if let Some(b'e' | b'E') = self.peek() {
                    let sign_length = usize::from(matches!(self.peek_at(1), Some(b'+' | b'-')));
                    if let Some(b'0'..=b'9') = self.peek_at(1 + sign_length) {
                        self.pos += 1 + sign_length;
                        self.digits();
                    }
                }
                let literal = std::str::from_utf8(&self.bytes[start..self.pos])
                    .map_err(|_| self.syntax(SyntaxReason::InvalidNumber))?;
                match check_number_token(literal) {
                    Ok(_kind) => Ok(()),
                    Err(NumberTokenRefused::IntegerTooLong) => {
                        Err(StrictJsonError::IntegerTooLong { offset: start })
                    }
                    Err(NumberTokenRefused::NonFiniteFloat) => {
                        Err(StrictJsonError::NonFiniteFloat { offset: start })
                    }
                    Err(NumberTokenRefused::NotANumber) => {
                        Err(self.syntax(SyntaxReason::InvalidNumber))
                    }
                }
            }
        }
    }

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
    /// (`clients/python/perennial/core/codec/json_value.py:156, 180, 294`), with no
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
            ("{\"\\u005f_perennial_x\":1}", 1),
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
        use crate::model_test_support::allocator::{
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

    /// Typical nested JSON (depth <= 32, <= 16 keys per object, <= 64 open
    /// keys across nesting, unescaped keys) performs zero heap allocations.
    #[test]
    fn typical_nested_json_checks_with_zero_heap_allocations() {
        use crate::model_test_support::allocator::{
            held_bytes_of_this_thread, peak_bytes_of_this_thread, start_peak_of_this_thread,
        };
        let mut items = Vec::new();
        for i in 0..200 {
            items.push(format!(
                r#"{{"id":{i},"customer":{{"email":"u{i}@example.com","address":{{"city":"Berlin","country":"DE","postal_code":"10115"}}}},"lines":[{{"sku":"SKU-{i}","qty":2,"unit_price":"19.99","currency":"EUR","tax_lines":[{{"rate":0.19,"amount":"3.80"}}]}}],"payment":{{"kind":"card","last4":"4242"}},"tags":["fast","eu"],"active":true,"note":null}}"#
            ));
        }
        let text = format!(r#"{{"orders":[{}]}}"#, items.join(","));
        for rule in [TextRule::Stored, TextRule::UserValue] {
            let before = held_bytes_of_this_thread();
            start_peak_of_this_thread();
            assert_eq!(check_json_text_with(&text, rule), Ok(()));
            let peak = peak_bytes_of_this_thread() - before;
            assert_eq!(
                peak, 0,
                "expected 0 heap bytes allocated for {rule:?}, saw {peak}"
            );
        }
    }

    /// Boundary floats around `f64::MAX`, `1e308`, leading zeros in exponent,
    /// underflow, and large integers match the oracle identically.
    #[test]
    fn boundary_numbers_match_oracle() {
        let mut cases: Vec<String> = vec![
            "0".into(),
            "-0".into(),
            "0.0".into(),
            "-0.0".into(),
            "1.7976931348623157e+308".into(),
            "-1.7976931348623157e+308".into(),
            "1.7976931348623158e+308".into(),
            "1.7976931348623159e+308".into(),
            "-1.7976931348623159e+308".into(),
            "9.99999999999999999999e307".into(),
            "1e308".into(),
            "1e309".into(),
            "1e-400".into(),
            "1e-999999999999".into(),
            "0.0e999999".into(),
            "0.0000000001e318".into(),
            "0.0000000001e319".into(),
            "1e000000000000000000000000307".into(),
            "1e000000000000000000000000308".into(),
            "1e000000000000000000000000309".into(),
            "1.".into(),
            "1.e5".into(),
            "1e".into(),
            "1e+".into(),
            "1e-".into(),
            "-".into(),
            "-a".into(),
            "-Inf".into(),
            "-Infinity".into(),
            "01".into(),
            "-01".into(),
        ];
        cases.push(format!("{}.5", "9".repeat(308)));
        cases.push(format!("{}.5", "9".repeat(309)));
        cases.push(format!("{}e0", "9".repeat(308)));
        cases.push(format!("{}e0", "9".repeat(309)));
        cases.push(format!("{}e-200", "9".repeat(400)));
        cases.push(format!("{}e-10", "9".repeat(400)));
        cases.push("9".repeat(MAX_INT_DIGITS));
        cases.push("9".repeat(MAX_INT_DIGITS + 1));
        cases.push(format!("-{}", "9".repeat(MAX_INT_DIGITS)));
        cases.push(format!("-{}", "9".repeat(MAX_INT_DIGITS + 1)));

        for num in &cases {
            for wrapped in [num.clone(), format!("[{num}]"), format!(r#"{{"n":{num}}}"#)] {
                assert_eq!(
                    read_text(&wrapped, TextRule::Stored),
                    oracle::read_text(&wrapped, TextRule::Stored),
                    "Stored mismatch on {wrapped}"
                );
                assert_eq!(
                    read_text(&wrapped, TextRule::UserValue).map(|_| ()),
                    oracle::read_text(&wrapped, TextRule::UserValue).map(|_| ()),
                    "UserValue mismatch on {wrapped}"
                );
                for chunk in [1, 7, 64] {
                    assert_eq!(
                        over_a_reader(wrapped.as_bytes(), TextRule::Stored, chunk),
                        oracle::check_bytes_with(wrapped.as_bytes(), TextRule::Stored),
                        "Stream(chunk={chunk}) mismatch on {wrapped}"
                    );
                }
            }
        }
    }

    /// Objects around the count of keys where a hash table begins, with
    /// repeated and escaped keys, have the answers of the reference reader.
    #[test]
    fn large_objects_and_deep_stacks_match_oracle() {
        // Test object sizes around linear -> table escalation and inline -> heap spill.
        for key_count in [15usize, 16, 17, 18, 32, 64, 65, 130] {
            let mut entries: Vec<String> = (0..key_count)
                .map(|i| format!(r#""key_name_{i:04}":{i}"#))
                .collect();
            let valid = format!("{{{}}}", entries.join(","));
            assert_eq!(
                read_text(&valid, TextRule::Stored),
                oracle::read_text(&valid, TextRule::Stored),
                "valid key_count={key_count}"
            );
            assert_eq!(
                over_a_reader(valid.as_bytes(), TextRule::Stored, 13),
                Ok(()),
                "stream valid key_count={key_count}"
            );

            // Duplicate of first key and of key at threshold boundary.
            for dup_idx in [0, key_count / 2, key_count - 1] {
                let mut with_dup = entries.clone();
                with_dup.push(format!(r#""key_name_{dup_idx:04}":999"#));
                let dup_json = format!("{{{}}}", with_dup.join(","));
                assert_eq!(
                    read_text(&dup_json, TextRule::Stored),
                    oracle::read_text(&dup_json, TextRule::Stored),
                    "dup key_count={key_count} dup_idx={dup_idx}"
                );
                assert_eq!(
                    over_a_reader(dup_json.as_bytes(), TextRule::Stored, 17),
                    oracle::check_bytes_with(dup_json.as_bytes(), TextRule::Stored),
                    "stream dup key_count={key_count} dup_idx={dup_idx}"
                );
            }

            // Escaped duplicate of key 0 (`\u006b` = `'k'`).
            entries.push(r#""\u006bey_name_0000":1"#.to_owned());
            let esc_dup = format!("{{{}}}", entries.join(","));
            assert_eq!(
                read_text(&esc_dup, TextRule::Stored),
                oracle::read_text(&esc_dup, TextRule::Stored),
                "escaped dup key_count={key_count}"
            );
        }

        // 100 open keys in 10 levels.
        let mut nested = String::from("1");
        for level in 0..10 {
            let mut fields = Vec::new();
            for k in 0..10 {
                fields.push(format!(r#""l{level}_k{k}":{k}"#));
            }
            fields.push(format!(r#""child":{nested}"#));
            nested = format!("{{{}}}", fields.join(","));
        }
        assert_eq!(
            read_text(&nested, TextRule::Stored),
            oracle::read_text(&nested, TextRule::Stored)
        );
        assert_eq!(
            over_a_reader(nested.as_bytes(), TextRule::UserValue, 29),
            Ok(())
        );

        // Nested >16-key parent containing a <=16-key child and another >16-key child.
        let inner_small = r#"{"a":1,"b":2,"c":3}"#;
        let inner_large: String = format!(
            "{{{}}}",
            (0..20)
                .map(|i| format!(r#""inner_{i}":{i}"#))
                .collect::<Vec<_>>()
                .join(",")
        );
        let outer_large: String = format!(
            "{{{}}}",
            (0..20)
                .map(|i| match i {
                    5 => format!(r#""p_{i}":{inner_small}"#),
                    12 => format!(r#""p_{i}":{inner_large}"#),
                    _ => format!(r#""p_{i}":{i}"#),
                })
                .collect::<Vec<_>>()
                .join(",")
        );
        assert_eq!(
            read_text(&outer_large, TextRule::Stored),
            oracle::read_text(&outer_large, TextRule::Stored)
        );
        // Duplicate in parent after nested children popped.
        let outer_dup = format!("{},\"p_0\":99}}", &outer_large[..outer_large.len() - 1]);
        assert_eq!(
            read_text(&outer_dup, TextRule::Stored),
            oracle::read_text(&outer_dup, TextRule::Stored)
        );
    }

    /// The check goes from calls to a list of the open values at one depth,
    /// and each rule has its bound. Around these depths the answers of the
    /// reference reader stay: for a good text, for a repeated key and an engine
    /// key at the bottom, and for a repeated key behind the nested value.
    #[test]
    fn the_answers_stay_around_each_depth_where_the_check_changes_its_way() {
        const NEAR: [usize; 4] = [
            LEVELS_ON_THE_CALL_STACK,
            32,
            MAX_VALUE_JSON_DEPTH,
            MAX_JSON_DEPTH,
        ];
        let bottoms = [
            "1",
            r#"{"a":1,"b":[{},[]]}"#,
            r#"{"a":1,"a":2}"#,
            r#"{"a":1,"\u0061":2}"#,
            r#"{"__h_x":1}"#,
            "[1,]",
        ];
        let wraps = [
            (r#"{"k":"#, "}"),
            ("[", "]"),
            (r#"[0,{"k":"#, r#","l":0},1]"#),
            (r#"{"\u006b":"#, r#","l":0}"#),
            (r#"{"k":"#, r#","k":0}"#),
        ];
        for near in NEAR {
            for depth in near - 3..=near + 2 {
                for (open, close) in wraps {
                    for bottom in bottoms {
                        let levels = match open {
                            r#"[0,{"k":"# => depth / 2,
                            _ => depth,
                        };
                        let text =
                            format!("{}{bottom}{}", open.repeat(levels), close.repeat(levels));
                        for rule in [TextRule::Stored, TextRule::UserValue] {
                            let expected = oracle::read_text(&text, rule);
                            let read = read_text(&text, rule);
                            match rule {
                                TextRule::Stored => assert_eq!(read, expected, "{text}"),
                                TextRule::UserValue => {
                                    assert_eq!(read.map(|_| ()), expected.map(|_| ()), "{text}");
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    /// The tag of a key comes from the 16 bytes that hold its end, or from the
    /// key alone near the end of a text. Both ways give one tag, so the second
    /// of two equal keys is found where the text ends too.
    #[test]
    fn a_key_has_one_tag_on_both_ways() {
        let chunk: [u8; CHUNK_BYTES] = *b"k\xc3\xa9y_0123456789Z";
        for length in 0..CHUNK_BYTES {
            assert_eq!(
                tag_in_chunk(&chunk, length),
                key_tag(&chunk[..length]),
                "{length}"
            );
        }
        for length in 0..=3 * CHUNK_BYTES {
            let key = "k".repeat(length);
            let twice = format!(r#"{{"{key}":1,"{key}":2}}"#);
            assert_eq!(
                check_json_text(&twice),
                Err(StrictJsonError::DuplicateKey { offset: length + 6 }),
                "{length}"
            );
            // Another last byte, and one byte more.
            let others = format!(r#"{{"{key}a":1,"{key}b":2,"{key}":3,"{key}ab":4}}"#);
            assert_eq!(check_json_text(&others), Ok(()), "{length}");
        }
    }

    /// Deterministic PRNG differential test over 2,000 generated valid,
    /// mutated, truncated, multi-fault, and non-UTF-8 inputs proving exact
    /// equivalence with the reference oracle across slice, stream, and range
    /// readers.
    #[test]
    fn differential_against_oracle_across_random_and_multi_fault_inputs() {
        struct Rng(u64);
        impl Rng {
            fn next(&mut self) -> u64 {
                let mut x = self.0;
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                self.0 = x;
                x
            }
            fn range(&mut self, upper: usize) -> usize {
                (self.next() as usize) % upper
            }
        }

        fn push_ws(rng: &mut Rng, out: &mut String) {
            if rng.range(4) == 0 {
                let ws = [' ', '\t', '\n', '\r'];
                for _ in 0..=rng.range(2) {
                    out.push(ws[rng.range(ws.len())]);
                }
            }
        }

        fn gen_key(rng: &mut Rng) -> String {
            match rng.range(12) {
                0 => "a".into(),
                1 => "id".into(),
                2 => "customer".into(),
                3 => "unit_price_long_key".into(),
                4 => "__h_x".into(),
                5 => "__perennial_k".into(),
                6 => "__builtin_task_code__".into(),
                7 => "\\u0061".into(),
                8 => "\\u005f_h_esc".into(),
                9 => "k\\n\\t\\\"\\\\".into(),
                10 => "caf\u{e9}".into(),
                _ => format!("k_{}", rng.range(24)),
            }
        }

        fn gen_fault_token(rng: &mut Rng) -> &'static str {
            const FAULTS: &[&str] = &[
                "NaN",
                "Infinity",
                "-Infinity",
                "1e400",
                "-1e400",
                "\"\\ud800\"",
                "\"\\udc00\"",
                "\"\\ud800\\u0041\"",
                "\"a\x01b\"",
                "\"\\x20\"",
                "\"\\u12G4\"",
                "01",
                "1.",
                "1e+",
                "-",
                "tru",
                "fals",
                "nul",
                "{1:2}",
                "[1,]",
                "{\"a\":1,\"a\":2}",
                "{\"a\":1,\"\\u0061\":2}",
                "{\"__h_k\":1}",
            ];
            FAULTS[rng.range(FAULTS.len())]
        }

        fn gen_value(rng: &mut Rng, depth: usize, out: &mut String, allow_fault: bool) {
            push_ws(rng, out);
            if allow_fault && rng.range(10) == 0 {
                out.push_str(gen_fault_token(rng));
                return;
            }
            if depth >= 6 {
                match rng.range(6) {
                    0 => out.push_str("null"),
                    1 => out.push_str("true"),
                    2 => out.push_str("false"),
                    3 => out.push_str(&format!("{}", (rng.next() as i64) % 100_000)),
                    4 => out.push_str(&format!("{}.{}e-2", rng.range(1000), rng.range(1000))),
                    _ => {
                        out.push('"');
                        out.push_str(&gen_key(rng));
                        out.push('"');
                    }
                }
                return;
            }
            match rng.range(8) {
                0 => out.push_str("null"),
                1 => out.push_str(if rng.range(2) == 0 { "true" } else { "false" }),
                2 => out.push_str(&format!("{}", (rng.next() as i64) % 1_000_000)),
                3 => out.push_str(&format!("-{}.{}", rng.range(999), rng.range(999))),
                4 => {
                    out.push('"');
                    out.push_str(&gen_key(rng));
                    out.push('"');
                }
                5 => {
                    out.push('[');
                    let n = rng.range(5);
                    for i in 0..n {
                        if i > 0 {
                            push_ws(rng, out);
                            out.push(',');
                        }
                        gen_value(rng, depth + 1, out, allow_fault);
                    }
                    push_ws(rng, out);
                    out.push(']');
                }
                _ => {
                    out.push('{');
                    let n = if rng.range(15) == 0 {
                        17 + rng.range(8)
                    } else {
                        rng.range(6)
                    };
                    for i in 0..n {
                        if i > 0 {
                            push_ws(rng, out);
                            out.push(',');
                        }
                        push_ws(rng, out);
                        out.push('"');
                        if n > 16 && rng.range(5) != 0 {
                            out.push_str(&format!("field_{i:02}"));
                        } else {
                            out.push_str(&gen_key(rng));
                        }
                        out.push('"');
                        push_ws(rng, out);
                        out.push(':');
                        gen_value(rng, depth + 1, out, allow_fault);
                    }
                    push_ws(rng, out);
                    out.push('}');
                }
            }
        }

        let mut rng = Rng(0x5EED_CAFE_1234_5678);
        for case_idx in 0..2000 {
            let mut text = String::new();
            let inject_fault = case_idx % 2 == 1;
            gen_value(&mut rng, 0, &mut text, inject_fault);
            push_ws(&mut rng, &mut text);
            if case_idx % 17 == 0 {
                text.push_str(" trailing");
            }
            if case_idx % 19 == 0 && text.len() > 2 {
                // Truncate at a valid UTF-8 char boundary.
                let mut cut = rng.range(text.len());
                while cut > 0 && !text.is_char_boundary(cut) {
                    cut -= 1;
                }
                text.truncate(cut);
            }

            let expected_stored = oracle::read_text(&text, TextRule::Stored);
            let actual_stored = read_text(&text, TextRule::Stored);
            assert_eq!(
                actual_stored, expected_stored,
                "case {case_idx} Stored mismatch on: {text:?}"
            );

            let expected_user = oracle::read_text(&text, TextRule::UserValue).map(|_| ());
            let actual_user = read_text(&text, TextRule::UserValue).map(|_| ());
            assert_eq!(
                actual_user, expected_user,
                "case {case_idx} UserValue mismatch on: {text:?}"
            );

            // Check `StrictScanner::skip_value` on valid and fault inputs.
            if !text.is_empty() {
                let mut scanner = StrictScanner::new(text.as_bytes());
                let mut keys = KeyTracker::new();
                let skip_res = scanner
                    .skip_value(&mut keys, TextRule::UserValue, 0)
                    .and_then(|_| scanner.expect_eof());
                assert_eq!(
                    skip_res, expected_user,
                    "case {case_idx} skip_value(UserValue) mismatch on: {text:?}"
                );
            }

            // Check top-level range extractors match oracle.
            assert_eq!(
                stored_object_member_ranges(&text),
                oracle::object_member_ranges(&text),
                "case {case_idx} object ranges mismatch on: {text:?}"
            );
            assert_eq!(
                stored_array_item_ranges(&text),
                oracle::array_item_ranges(&text),
                "case {case_idx} array ranges mismatch on: {text:?}"
            );

            // Check streaming reader at rotating small chunk sizes.
            if case_idx % 4 == 0 {
                let chunk = [1usize, 3, 7, 19, 64][case_idx % 5];
                assert_eq!(
                    over_a_reader(text.as_bytes(), TextRule::Stored, chunk),
                    expected_stored.map(|_| ()),
                    "case {case_idx} stream(Stored, chunk={chunk}) mismatch on: {text:?}"
                );
                assert_eq!(
                    over_a_reader(text.as_bytes(), TextRule::UserValue, chunk),
                    expected_user,
                    "case {case_idx} stream(UserValue, chunk={chunk}) mismatch on: {text:?}"
                );
            }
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
            "{\"\\u005f_perennial_x\":1}".to_owned(),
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
        use crate::model_test_support::allocator::{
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

    /// A value with two faults is refused for the first one in the order of its
    /// text, with the same variant, text, and byte offset in both slice and
    /// stream checkers.
    #[test]
    fn of_two_faults_the_first_in_text_order_wins() {
        let deep_301 = format!(
            "{}{}",
            "[".repeat(MAX_JSON_DEPTH + 1),
            "]".repeat(MAX_JSON_DEPTH + 1)
        );
        let deep_201 = format!(
            "{}{}",
            "[".repeat(MAX_VALUE_JSON_DEPTH + 1),
            "]".repeat(MAX_VALUE_JSON_DEPTH + 1)
        );
        let long_int = "9".repeat(MAX_INT_DIGITS + 1);

        let stored_cases: Vec<(String, StrictJsonError)> = vec![
            (
                r#"{"a":1,"a":2,"b":NaN}"#.to_owned(),
                StrictJsonError::DuplicateKey { offset: 7 },
            ),
            (
                r#"{"b":NaN,"a":1,"a":2}"#.to_owned(),
                StrictJsonError::NonStandardConstant {
                    offset: 5,
                    constant: JsonConstant::Nan,
                },
            ),
            (
                r#"{"a":"\ud800","b":1e400}"#.to_owned(),
                StrictJsonError::LoneSurrogate { offset: 5 },
            ),
            (
                r#"{"b":1e400,"a":"\ud800"}"#.to_owned(),
                StrictJsonError::NonFiniteFloat { offset: 5 },
            ),
            (
                format!(r#"{{"a":{long_int},"b":NaN}}"#),
                StrictJsonError::IntegerTooLong { offset: 5 },
            ),
            (
                format!(r#"{{"b":NaN,"a":{long_int}}}"#),
                StrictJsonError::NonStandardConstant {
                    offset: 5,
                    constant: JsonConstant::Nan,
                },
            ),
            (
                format!(r#"{{"a":{deep_301},"b":NaN}}"#),
                StrictJsonError::TooDeep {
                    limit: MAX_JSON_DEPTH,
                },
            ),
            (
                format!(r#"{{"b":NaN,"a":{deep_301}}}"#),
                StrictJsonError::NonStandardConstant {
                    offset: 5,
                    constant: JsonConstant::Nan,
                },
            ),
            (
                "\"ab\x01\\ud800\"".to_owned(),
                StrictJsonError::Syntax {
                    offset: 3,
                    reason: SyntaxReason::ControlCharacterInString,
                },
            ),
            (
                "\"ab\\ud800\x01\"".to_owned(),
                StrictJsonError::LoneSurrogate { offset: 0 },
            ),
        ];

        for (text, expected) in &stored_cases {
            assert_eq!(check_json_text(text).as_ref(), Err(expected), "{text}");
            assert_eq!(
                over_a_reader(text.as_bytes(), TextRule::Stored, 7).as_ref(),
                Err(expected),
                "stream: {text}"
            );
        }

        let user_cases: Vec<(String, StrictJsonError)> = vec![
            (
                r#"{"__h_x":1,"a":1,"a":2}"#.to_owned(),
                StrictJsonError::EngineKey { offset: 1 },
            ),
            (
                r#"{"a":1,"a":2,"__h_x":1}"#.to_owned(),
                StrictJsonError::DuplicateKey { offset: 7 },
            ),
            (
                format!(r#"{{"__h_x":1,"d":{deep_201}}}"#),
                StrictJsonError::EngineKey { offset: 1 },
            ),
            (
                format!(r#"{{"d":{deep_201},"__h_x":1}}"#),
                StrictJsonError::TooDeep {
                    limit: MAX_VALUE_JSON_DEPTH,
                },
            ),
        ];

        for (text, expected) in &user_cases {
            assert_eq!(
                check_json_text_with(text, TextRule::UserValue).as_ref(),
                Err(expected),
                "{text}"
            );
            assert_eq!(
                over_a_reader(text.as_bytes(), TextRule::UserValue, 7).as_ref(),
                Err(expected),
                "stream user: {text}"
            );
        }
    }

    #[test]
    fn objects_larger_than_linear_threshold_detect_duplicates_and_accept_unique_keys() {
        let mut unique = String::from("{");
        for i in 0..200 {
            if i > 0 {
                unique.push(',');
            }
            unique.push_str(&format!(r#""k{i}":{i}"#));
        }
        unique.push('}');
        assert_eq!(check_json_text(&unique), Ok(()));
        assert_eq!(
            over_a_reader(unique.as_bytes(), TextRule::Stored, 19),
            Ok(())
        );

        let mut dup = unique[..unique.len() - 1].to_owned();
        let dup_offset = dup.len() + 1;
        dup.push_str(r#","k42":999}"#);
        assert_eq!(
            check_json_text(&dup),
            Err(StrictJsonError::DuplicateKey { offset: dup_offset })
        );
        assert_eq!(
            over_a_reader(dup.as_bytes(), TextRule::Stored, 19),
            Err(StrictJsonError::DuplicateKey { offset: dup_offset })
        );
    }

    /// Checking thousands of nested objects allocates no per-key `String` and
    /// no per-object `HashSet`: peak heap stays tiny and constant.
    #[test]
    fn checking_many_objects_uses_bounded_constant_heap() {
        use crate::model_test_support::allocator::{
            held_bytes_of_this_thread, peak_bytes_of_this_thread, start_peak_of_this_thread,
        };
        let mut text = String::from("[");
        for i in 0..2_000 {
            if i > 0 {
                text.push(',');
            }
            text.push_str(&format!(
                r#"{{"id":{i},"name":"rec_{i}","score":1.25,"active":true,"meta":{{"region":"EU","tier":"PLUS"}}}}"#
            ));
        }
        text.push(']');
        let before = held_bytes_of_this_thread();
        start_peak_of_this_thread();
        assert_eq!(check_json_text(&text), Ok(()));
        let peak = peak_bytes_of_this_thread() - before;
        assert!(
            peak <= CHECK_OVERHEAD_BOUND_BYTES,
            "checking 2,000 nested objects peaked at {peak} bytes (bound {CHECK_OVERHEAD_BOUND_BYTES})",
        );
    }

    /// Skips `text` in stops of `values` values. Gives how often it stopped, or
    /// the fault. The tracker is empty again in both cases.
    fn skip_in_stops(text: &str, values: u32) -> Result<usize, StrictJsonError> {
        let mut scanner = StrictScanner::new(text.as_bytes());
        let mut keys = KeyTracker::new();
        let mut skip = ValueSkip::new(0);
        let mut stops = 0;
        let answer = loop {
            let mut values_left = values;
            match skip.advance(&mut scanner, &mut keys, TextRule::Stored, &mut values_left) {
                Ok(SkipStop::Paused) => stops += 1,
                Ok(SkipStop::Ended) => break Ok(stops),
                Err(fault) => break Err(fault),
            }
        };
        assert!(keys.entries.is_empty() && keys.arena.is_empty());
        assert!(answer.is_err() || scanner.pos() == text.len());
        answer
    }

    #[test]
    fn a_skip_that_stops_after_each_value_ends_at_the_same_place() {
        let text = r#"{"a":[1,{"b\n":[]},"t"],"c":{"d":null}}"#;

        // The values: the outer object, the array, 1, the object, the empty array, "t", the last object and null.
        assert_eq!(skip_in_stops(text, 1), Ok(7));
        assert_eq!(skip_in_stops(text, u32::MAX), Ok(0));
    }

    #[test]
    fn a_skip_that_stops_refuses_the_fault_of_the_whole_text() {
        for text in [
            r#"{"a":{"b":1,"b":2}}"#,
            r#"[[1,]]"#,
            r#"{"a" 1}"#,
            "[1 2]",
            "[1",
        ] {
            let whole = check_json_text(text).expect_err("a fault");

            assert_eq!(skip_in_stops(text, 1), Err(whole.clone()), "{text}");
            assert_eq!(skip_in_stops(text, u32::MAX), Err(whole), "{text}");
        }
    }
}
