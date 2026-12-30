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
//! Performance:
//! - String scanning uses `memchr::memchr2` plus 8-byte SWAR control-character
//!   detection instead of byte-by-byte reads.
//! - Unescaped object keys borrow `&[u8]` directly from the input slice; escaped
//!   or streamed keys reuse one byte arena truncated when each object closes
//!   (zero `String` allocations per key).
//! - Objects with up to [`KEYS_LINEAR_THRESHOLD`] keys compare key hashes in a
//!   flat stack slice (zero `HashSet` allocations per object); larger objects
//!   borrow a reusable open-addressed hash table from an internal pool.

use std::borrow::Cow;
use std::collections::hash_map::RandomState;
use std::hash::BuildHasher;
use std::ops::Range;
use std::sync::OnceLock;

use super::user_value::{is_engine_key, MAX_VALUE_JSON_DEPTH};

/// The deepest nesting of arrays and objects that the boundary accepts
/// (Python `MAX_JSON_DEPTH`).
pub const MAX_JSON_DEPTH: usize = 300;

/// The most digits of an integer (Python `sys.get_int_max_str_digits()`
/// default). The sign does not count.
pub const MAX_INT_DIGITS: usize = 4300;

/// Objects with at most this many keys check for duplicates linearly over a
/// compact slice of key hashes (zero table allocation). Larger objects use a
/// pooled open-addressed index table.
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
    read_slice_text(text, rule, None, None).map(|_shape| ())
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
    read_slice_text(text, TextRule::Stored, None, None)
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
    let mut scanner = StrictScanner::new(text.as_bytes());
    scanner.skip_ws();
    if scanner.peek_byte() != Some(b'{') {
        return Err(scanner.syntax(SyntaxReason::UnexpectedCharacter));
    }
    let mut members: Vec<(String, Range<usize>)> = Vec::new();
    let _shape = read_slice_text(text, TextRule::Stored, Some(&mut members), None)?;
    Ok(members)
}

/// The byte ranges of the items of the top-level JSON array `text` that
/// passed the strict read rule. One reader checks the text and finds the item
/// text. Pure.
pub(crate) fn stored_array_item_ranges(text: &str) -> Result<Vec<Range<usize>>, StrictJsonError> {
    if text.is_empty() {
        return Err(StrictJsonError::Empty);
    }
    let mut scanner = StrictScanner::new(text.as_bytes());
    scanner.skip_ws();
    if scanner.peek_byte() != Some(b'[') {
        return Err(scanner.syntax(SyntaxReason::UnexpectedCharacter));
    }
    let mut items: Vec<Range<usize>> = Vec::new();
    let _shape = read_slice_text(text, TextRule::Stored, None, Some(&mut items))?;
    Ok(items)
}

// --- SIMD/SWAR string scanning helpers ---

/// Returns the byte offset of the first control character (`< 0x20`) in `slice`,
/// or `None` if all bytes are `>= 0x20`.
///
/// Processes 8 bytes per iteration using SWAR: a byte `b` satisfies `b < 0x20`
/// iff `(b & 0xE0) == 0`, detected via the Mycroft zero-byte formula on
/// `w & 0xE0E0_E0E0_E0E0_E0E0`.
#[inline]
fn first_control_byte(slice: &[u8]) -> Option<usize> {
    const MASK_TOP3: u64 = 0xE0E0_E0E0_E0E0_E0E0;
    const LO_BITS: u64 = 0x0101_0101_0101_0101;
    const HI_BITS: u64 = 0x8080_8080_8080_8080;

    let mut i = 0usize;
    let len = slice.len();
    while i + 8 <= len {
        let word = u64::from_ne_bytes([
            slice[i],
            slice[i + 1],
            slice[i + 2],
            slice[i + 3],
            slice[i + 4],
            slice[i + 5],
            slice[i + 6],
            slice[i + 7],
        ]);
        let masked = word & MASK_TOP3;
        if (masked.wrapping_sub(LO_BITS) & !masked & HI_BITS) != 0 {
            for (offset, &byte) in slice[i..i + 8].iter().enumerate() {
                if byte < 0x20 {
                    return Some(i + offset);
                }
            }
        }
        i += 8;
    }
    while i < len {
        if slice[i] < 0x20 {
            return Some(i);
        }
        i += 1;
    }
    None
}

// --- Reusable zero-copy / zero-HashSet object key tracker ---

fn hash_state() -> &'static RandomState {
    static STATE: OnceLock<RandomState> = OnceLock::new();
    STATE.get_or_init(RandomState::new)
}

#[inline]
fn hash_key_bytes(bytes: &[u8]) -> u64 {
    hash_state().hash_one(bytes)
}

/// Where an object key's unescaped UTF-8 bytes live.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum KeySpan {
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
    hash: u64,
    span: KeySpan,
}

/// Scope mark for one open JSON object in [`KeyTracker`].
#[derive(Clone, Copy)]
pub(super) struct ObjectKeyMark {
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
    pub(super) fn new() -> Self {
        Self {
            entries: Vec::new(),
            arena: Vec::new(),
            tables: Vec::new(),
            table_in_use: Vec::new(),
        }
    }

    #[inline]
    pub(super) fn enter(&self) -> ObjectKeyMark {
        ObjectKeyMark {
            first_entry: self.entries.len(),
            arena_len: self.arena.len(),
            table_slot: None,
        }
    }

    #[inline]
    pub(super) fn exit(&mut self, mark: ObjectKeyMark) {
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
    pub(super) fn insert(&mut self, mark: &mut ObjectKeyMark, input: &[u8], span: KeySpan) -> bool {
        let bytes = match span {
            KeySpan::Input { start, len } => &input[start..start + len],
            KeySpan::Arena { start, len } => &self.arena[start..start + len],
        };
        let hash = hash_key_bytes(bytes);

        if let Some(slot) = mark.table_slot {
            return self.insert_into_table(mark, slot, input, hash, span);
        }

        let existing = &self.entries[mark.first_entry..];
        for entry in existing {
            if entry.hash == hash && self.span_bytes(input, entry.span) == bytes {
                return false;
            }
        }

        if existing.len() >= KEYS_LINEAR_THRESHOLD {
            let slot = self.acquire_table(mark.first_entry);
            mark.table_slot = Some(slot);
            return self.insert_into_table(mark, slot, input, hash, span);
        }

        self.entries.push(KeyEntry { hash, span });
        true
    }

    fn acquire_table(&mut self, first_entry: usize) -> usize {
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
            let h = self.entries[first_entry + local_idx].hash;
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
                self.entries.push(KeyEntry { hash, span });
                self.tables[slot][pos] = (local_idx + 1) as u32;
                return true;
            }
            let entry = self.entries[mark.first_entry + (cell as usize - 1)];
            if entry.hash == hash {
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
            let h = self.entries[first_entry + local_idx].hash;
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
    pub(super) const fn found_name(self, is_float: bool) -> &'static str {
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
    pub(super) range: Range<usize>,
    pub(super) lexeme: &'a str,
    pub(super) kind: NumKind<'a>,
}

#[derive(Debug, Clone, Copy)]
pub(super) enum NumKind<'a> {
    I64(i64),
    U64(u64),
    BigInt(&'a str),
    Float(f64),
}

impl NumKind<'_> {
    pub(super) const fn is_float(&self) -> bool {
        matches!(self, Self::Float(_))
    }

    pub(super) const fn found_name(&self) -> &'static str {
        if self.is_float() {
            "float"
        } else {
            "int"
        }
    }
}

/// Single shared strict UTF-8 JSON slice scanner for `strict_read` and `type_plan`.
pub(super) struct StrictScanner<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> StrictScanner<'a> {
    #[inline]
    pub(super) fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, pos: 0 }
    }

    #[inline]
    pub(super) fn from_pos(bytes: &'a [u8], pos: usize) -> Self {
        Self { bytes, pos }
    }

    #[inline]
    pub(super) fn bytes(&self) -> &'a [u8] {
        self.bytes
    }

    #[inline]
    pub(super) fn pos(&self) -> usize {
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

    #[inline]
    pub(super) fn skip_ws(&mut self) {
        let bytes = self.bytes;
        let mut p = self.pos;
        while p < bytes.len() && matches!(bytes[p], b' ' | b'\t' | b'\n' | b'\r') {
            p += 1;
        }
        self.pos = p;
    }

    #[inline]
    pub(super) fn peek_byte(&mut self) -> Option<u8> {
        self.skip_ws();
        self.bytes.get(self.pos).copied()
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
        let Some(&b) = self.bytes.get(self.pos) else {
            return Err(self.syntax(SyntaxReason::UnexpectedEnd));
        };
        match b {
            b'n' => Ok(JsonKind::Null),
            b't' | b'f' => Ok(JsonKind::Bool),
            b'"' => Ok(JsonKind::String),
            b'[' => Ok(JsonKind::Array),
            b'{' => Ok(JsonKind::Object),
            b'-' => {
                if self.bytes[self.pos..].starts_with(b"-Infinity") {
                    Err(StrictJsonError::NonStandardConstant {
                        offset: self.pos,
                        constant: JsonConstant::NegativeInfinity,
                    })
                } else {
                    Ok(JsonKind::Number)
                }
            }
            b'0'..=b'9' => Ok(JsonKind::Number),
            b'N' if self.bytes[self.pos..].starts_with(b"NaN") => {
                Err(StrictJsonError::NonStandardConstant {
                    offset: self.pos,
                    constant: JsonConstant::Nan,
                })
            }
            b'I' if self.bytes[self.pos..].starts_with(b"Infinity") => {
                Err(StrictJsonError::NonStandardConstant {
                    offset: self.pos,
                    constant: JsonConstant::Infinity,
                })
            }
            _ => Err(self.syntax(SyntaxReason::UnexpectedCharacter)),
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

    /// Skip a JSON string in place using `memchr2` + 8-byte SWAR control-byte
    /// checks. Allocates zero bytes even for strings containing escapes.
    #[inline]
    pub(super) fn skip_string(&mut self) -> Result<(), StrictJsonError> {
        self.skip_ws();
        let string_start = self.pos;
        match self.bytes.get(self.pos) {
            Some(b'"') => self.pos += 1,
            None => return Err(self.syntax(SyntaxReason::UnexpectedEnd)),
            Some(_) => return Err(self.syntax(SyntaxReason::UnexpectedCharacter)),
        }
        loop {
            let rest = &self.bytes[self.pos..];
            match memchr::memchr2(b'"', b'\\', rest) {
                None => {
                    if let Some(ctrl) = first_control_byte(rest) {
                        self.pos += ctrl;
                        return Err(self.syntax(SyntaxReason::ControlCharacterInString));
                    }
                    self.pos = self.bytes.len();
                    return Err(self.syntax(SyntaxReason::UnexpectedEnd));
                }
                Some(idx) => {
                    let plain = &rest[..idx];
                    if let Some(ctrl) = first_control_byte(plain) {
                        self.pos += ctrl;
                        return Err(self.syntax(SyntaxReason::ControlCharacterInString));
                    }
                    let hit = rest[idx];
                    self.pos += idx + 1;
                    if hit == b'"' {
                        return Ok(());
                    }
                    let _ = self.scan_escape(string_start)?;
                }
            }
        }
    }

    /// Scan a JSON string into either a zero-copy `KeySpan::Input` slice (no
    /// escapes) or appended into `arena` as `KeySpan::Arena` (with escapes).
    #[inline]
    pub(super) fn scan_key_span(
        &mut self,
        arena: &mut Vec<u8>,
    ) -> Result<KeySpan, StrictJsonError> {
        self.skip_ws();
        let string_start = self.pos;
        match self.bytes.get(self.pos) {
            Some(b'"') => self.pos += 1,
            None => return Err(self.syntax(SyntaxReason::UnexpectedEnd)),
            Some(_) => return Err(self.syntax(SyntaxReason::UnexpectedCharacter)),
        }
        let content_start = self.pos;
        let rest = &self.bytes[content_start..];
        match memchr::memchr2(b'"', b'\\', rest) {
            None => {
                if let Some(ctrl) = first_control_byte(rest) {
                    self.pos = content_start + ctrl;
                    return Err(self.syntax(SyntaxReason::ControlCharacterInString));
                }
                self.pos = self.bytes.len();
                Err(self.syntax(SyntaxReason::UnexpectedEnd))
            }
            Some(idx) => {
                let plain = &rest[..idx];
                if let Some(ctrl) = first_control_byte(plain) {
                    self.pos = content_start + ctrl;
                    return Err(self.syntax(SyntaxReason::ControlCharacterInString));
                }
                if rest[idx] == b'"' {
                    self.pos = content_start + idx + 1;
                    return Ok(KeySpan::Input {
                        start: content_start,
                        len: idx,
                    });
                }
                let arena_start = arena.len();
                arena.extend_from_slice(plain);
                self.pos = content_start + idx + 1;
                self.scan_escaped_tail(string_start, arena)?;
                Ok(KeySpan::Arena {
                    start: arena_start,
                    len: arena.len() - arena_start,
                })
            }
        }
    }

    /// Scan a JSON string, borrowing directly from input when unescaped or
    /// unescaping via `scratch` when escapes are present.
    #[inline]
    pub(super) fn scan_str(
        &mut self,
        scratch: &mut Vec<u8>,
    ) -> Result<Cow<'a, str>, StrictJsonError> {
        self.skip_ws();
        let string_start = self.pos;
        match self.bytes.get(self.pos) {
            Some(b'"') => self.pos += 1,
            None => return Err(self.syntax(SyntaxReason::UnexpectedEnd)),
            Some(_) => return Err(self.syntax(SyntaxReason::UnexpectedCharacter)),
        }
        let content_start = self.pos;
        let rest = &self.bytes[content_start..];
        match memchr::memchr2(b'"', b'\\', rest) {
            None => {
                if let Some(ctrl) = first_control_byte(rest) {
                    self.pos = content_start + ctrl;
                    return Err(self.syntax(SyntaxReason::ControlCharacterInString));
                }
                self.pos = self.bytes.len();
                Err(self.syntax(SyntaxReason::UnexpectedEnd))
            }
            Some(idx) => {
                let plain = &rest[..idx];
                if let Some(ctrl) = first_control_byte(plain) {
                    self.pos = content_start + ctrl;
                    return Err(self.syntax(SyntaxReason::ControlCharacterInString));
                }
                if rest[idx] == b'"' {
                    self.pos = content_start + idx + 1;
                    let s = std::str::from_utf8(plain).map_err(|_| StrictJsonError::Syntax {
                        offset: string_start,
                        reason: SyntaxReason::InvalidEscape,
                    })?;
                    return Ok(Cow::Borrowed(s));
                }
                scratch.clear();
                scratch.extend_from_slice(plain);
                self.pos = content_start + idx + 1;
                self.scan_escaped_tail(string_start, scratch)?;
                let s = std::str::from_utf8(scratch.as_slice()).map_err(|_| {
                    StrictJsonError::Syntax {
                        offset: string_start,
                        reason: SyntaxReason::InvalidEscape,
                    }
                })?;
                Ok(Cow::Owned(s.to_owned()))
            }
        }
    }

    #[cold]
    fn scan_escaped_tail(
        &mut self,
        string_start: usize,
        out: &mut Vec<u8>,
    ) -> Result<(), StrictJsonError> {
        let mut ch_buf = [0u8; 4];
        // We just consumed the first `\`.
        let first_ch = self.scan_escape(string_start)?;
        out.extend_from_slice(first_ch.encode_utf8(&mut ch_buf).as_bytes());
        loop {
            let rest = &self.bytes[self.pos..];
            match memchr::memchr2(b'"', b'\\', rest) {
                None => {
                    if let Some(ctrl) = first_control_byte(rest) {
                        self.pos += ctrl;
                        return Err(self.syntax(SyntaxReason::ControlCharacterInString));
                    }
                    self.pos = self.bytes.len();
                    return Err(self.syntax(SyntaxReason::UnexpectedEnd));
                }
                Some(idx) => {
                    let plain = &rest[..idx];
                    if let Some(ctrl) = first_control_byte(plain) {
                        self.pos += ctrl;
                        return Err(self.syntax(SyntaxReason::ControlCharacterInString));
                    }
                    out.extend_from_slice(plain);
                    let hit = rest[idx];
                    self.pos += idx + 1;
                    if hit == b'"' {
                        return Ok(());
                    }
                    let ch = self.scan_escape(string_start)?;
                    out.extend_from_slice(ch.encode_utf8(&mut ch_buf).as_bytes());
                }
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
        let bytes = self.bytes;
        let len = bytes.len();
        let mut p = start;

        let negative = if p < len && bytes[p] == b'-' {
            if bytes[p..].starts_with(b"-Infinity") {
                return Err(StrictJsonError::NonStandardConstant {
                    offset: p,
                    constant: JsonConstant::NegativeInfinity,
                });
            }
            p += 1;
            true
        } else {
            false
        };

        let int_start = p;
        match bytes.get(p) {
            Some(b'0') => p += 1,
            Some(b'1'..=b'9') => {
                p += 1;
                while p < len && bytes[p].is_ascii_digit() {
                    p += 1;
                }
            }
            None => {
                self.pos = p;
                return Err(self.syntax(SyntaxReason::UnexpectedEnd));
            }
            Some(_) => {
                self.pos = p;
                return Err(self.syntax(SyntaxReason::InvalidNumber));
            }
        }
        let int_digits = p - int_start;

        let mut is_float = false;
        if p < len && bytes[p] == b'.' && bytes.get(p + 1).is_some_and(u8::is_ascii_digit) {
            is_float = true;
            p += 1;
            while p < len && bytes[p].is_ascii_digit() {
                p += 1;
            }
        }
        if p < len && matches!(bytes[p], b'e' | b'E') {
            // `1e` reads as `1` followed by trailing data: the exponent counts
            // only when a digit follows its marker and optional sign.
            let sign_len = usize::from(matches!(bytes.get(p + 1), Some(b'+' | b'-')));
            if bytes.get(p + 1 + sign_len).is_some_and(u8::is_ascii_digit) {
                is_float = true;
                p += 1 + sign_len;
                while p < len && bytes[p].is_ascii_digit() {
                    p += 1;
                }
            }
        }

        self.pos = p;
        let lexeme = std::str::from_utf8(&bytes[start..p])
            .map_err(|_| self.syntax(SyntaxReason::InvalidNumber))?;

        if is_float {
            let f = lexeme
                .parse::<f64>()
                .map_err(|_| self.syntax(SyntaxReason::InvalidNumber))?;
            if !f.is_finite() {
                return Err(StrictJsonError::NonFiniteFloat { offset: start });
            }
            return Ok(ScannedNumber {
                range: start..p,
                lexeme,
                kind: NumKind::Float(f),
            });
        }

        if int_digits > MAX_INT_DIGITS {
            return Err(StrictJsonError::IntegerTooLong { offset: start });
        }

        let kind = if int_digits <= 18 {
            let mut acc: u64 = 0;
            for &d in &bytes[int_start..p] {
                acc = acc * 10 + u64::from(d - b'0');
            }
            if negative {
                NumKind::I64(-(acc as i64))
            } else {
                NumKind::I64(acc as i64)
            }
        } else if let Ok(v) = lexeme.parse::<i64>() {
            NumKind::I64(v)
        } else if !negative {
            match lexeme.parse::<u64>() {
                Ok(v) => NumKind::U64(v),
                Err(_) => NumKind::BigInt(lexeme),
            }
        } else {
            NumKind::BigInt(lexeme)
        };

        Ok(ScannedNumber {
            range: start..p,
            lexeme,
            kind,
        })
    }

    /// Skip one complete JSON value with an explicit heap stack, enforcing
    /// every strict JSON rule (syntax, constants, finite floats, digit limit,
    /// lone surrogates, depth limit, duplicate keys, and engine keys under
    /// `TextRule::UserValue`) in strict left-to-right text order.
    pub(super) fn skip_value(
        &mut self,
        keys: &mut KeyTracker,
        rule: TextRule,
        base_depth: usize,
    ) -> Result<Range<usize>, StrictJsonError> {
        enum SkipFrame {
            Array {
                need_comma: bool,
            },
            Object {
                mark: ObjectKeyMark,
                need_comma: bool,
            },
        }

        self.skip_ws();
        let start = self.pos;
        let max_depth = rule.max_depth();
        let mut stack: Vec<SkipFrame> = Vec::new();
        let input = self.bytes;

        let cleanup = |keys: &mut KeyTracker, stack: &mut Vec<SkipFrame>| {
            while let Some(frame) = stack.pop() {
                if let SkipFrame::Object { mark, .. } = frame {
                    keys.exit(mark);
                }
            }
        };

        let result: Result<(), StrictJsonError> = (|| loop {
            match self.peek_kind()? {
                JsonKind::Null => self.scan_null()?,
                JsonKind::Bool => {
                    let _ = self.scan_bool()?;
                }
                JsonKind::Number => {
                    let _ = self.scan_number()?;
                }
                JsonKind::String => self.skip_string()?,
                JsonKind::Array => {
                    if base_depth + stack.len() + 1 > max_depth {
                        return Err(StrictJsonError::TooDeep { limit: max_depth });
                    }
                    self.pos += 1;
                    stack.push(SkipFrame::Array { need_comma: false });
                }
                JsonKind::Object => {
                    if base_depth + stack.len() + 1 > max_depth {
                        return Err(StrictJsonError::TooDeep { limit: max_depth });
                    }
                    self.pos += 1;
                    let mark = keys.enter();
                    stack.push(SkipFrame::Object {
                        mark,
                        need_comma: false,
                    });
                }
            }

            loop {
                match stack.last_mut() {
                    None => return Ok(()),
                    Some(SkipFrame::Array { need_comma }) => {
                        if *need_comma {
                            if self.consume_byte(b',') {
                                break;
                            }
                            if self.consume_byte(b']') {
                                let _ = stack.pop();
                                continue;
                            }
                            return Err(match self.peek_byte() {
                                None => self.syntax(SyntaxReason::UnexpectedEnd),
                                Some(_) => self.syntax(SyntaxReason::UnexpectedCharacter),
                            });
                        }
                        if self.consume_byte(b']') {
                            let _ = stack.pop();
                            continue;
                        }
                        *need_comma = true;
                        break;
                    }
                    Some(SkipFrame::Object { mark, need_comma }) => {
                        if *need_comma {
                            if !self.consume_byte(b',') {
                                if self.consume_byte(b'}') {
                                    if let Some(SkipFrame::Object { mark, .. }) = stack.pop() {
                                        keys.exit(mark);
                                    }
                                    continue;
                                }
                                return Err(match self.peek_byte() {
                                    None => self.syntax(SyntaxReason::UnexpectedEnd),
                                    Some(_) => self.syntax(SyntaxReason::UnexpectedCharacter),
                                });
                            }
                        } else if self.consume_byte(b'}') {
                            if let Some(SkipFrame::Object { mark, .. }) = stack.pop() {
                                keys.exit(mark);
                            }
                            continue;
                        } else {
                            *need_comma = true;
                        }

                        self.skip_ws();
                        let key_offset = self.pos;
                        let span = self.scan_key_span(&mut keys.arena)?;
                        if rule == TextRule::UserValue && is_engine_key(keys.span_str(input, span))
                        {
                            return Err(StrictJsonError::EngineKey { offset: key_offset });
                        }
                        if !keys.insert(mark, input, span) {
                            return Err(StrictJsonError::DuplicateKey { offset: key_offset });
                        }
                        if !self.consume_byte(b':') {
                            return Err(match self.peek_byte() {
                                None => self.syntax(SyntaxReason::UnexpectedEnd),
                                Some(_) => self.syntax(SyntaxReason::UnexpectedCharacter),
                            });
                        }
                        break;
                    }
                }
            }
        })();

        cleanup(keys, &mut stack);
        result?;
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

// --- Core slice reader (`read_slice_text`) built on `StrictScanner` + `KeyTracker` ---

/// Explicit-stack strict JSON checker over an in-memory UTF-8 slice.
/// Zero `String` per key, zero `HashSet` per small object, SIMD/SWAR string
/// scanning, strict left-to-right first-fault ordering.
fn read_slice_text(
    text: &str,
    rule: TextRule,
    mut members_out: Option<&mut Vec<(String, Range<usize>)>>,
    mut array_items_out: Option<&mut Vec<Range<usize>>>,
) -> Result<TextShape, StrictJsonError> {
    if text.is_empty() {
        return Err(StrictJsonError::Empty);
    }

    enum Frame {
        Array {
            need_comma: bool,
            item_start: Option<usize>,
        },
        Object {
            mark: ObjectKeyMark,
            need_comma: bool,
            member_record: Option<(String, usize)>,
        },
    }

    let input = text.as_bytes();
    let mut scanner = StrictScanner::new(input);
    let mut keys = KeyTracker::new();
    let mut stack: Vec<Frame> = Vec::new();
    let max_depth = rule.max_depth();
    let mut deepest: usize = 0;
    let mut engine_key: Option<EngineKeyFound> = None;

    scanner.skip_ws();
    loop {
        match scanner.peek_kind()? {
            JsonKind::Null => scanner.scan_null()?,
            JsonKind::Bool => {
                let _ = scanner.scan_bool()?;
            }
            JsonKind::Number => {
                let _ = scanner.scan_number()?;
            }
            JsonKind::String => scanner.skip_string()?,
            JsonKind::Array => {
                let next_depth = stack.len() + 1;
                if next_depth > max_depth {
                    return Err(StrictJsonError::TooDeep { limit: max_depth });
                }
                deepest = deepest.max(next_depth);
                scanner.pos += 1;
                stack.push(Frame::Array {
                    need_comma: false,
                    item_start: None,
                });
            }
            JsonKind::Object => {
                let next_depth = stack.len() + 1;
                if next_depth > max_depth {
                    return Err(StrictJsonError::TooDeep { limit: max_depth });
                }
                deepest = deepest.max(next_depth);
                scanner.pos += 1;
                let mark = keys.enter();
                stack.push(Frame::Object {
                    mark,
                    need_comma: false,
                    member_record: None,
                });
            }
        }

        loop {
            let depth = stack.len();
            match stack.last_mut() {
                None => {
                    scanner.expect_eof()?;
                    return Ok(TextShape {
                        deepest,
                        engine_key,
                    });
                }
                Some(Frame::Array {
                    need_comma,
                    item_start,
                }) => {
                    if let Some(start) = item_start.take() {
                        if let Some(items) = array_items_out.as_deref_mut() {
                            items.push(start..scanner.pos());
                        }
                    }
                    if *need_comma {
                        if scanner.consume_byte(b',') {
                            if depth == 1 && array_items_out.is_some() {
                                scanner.skip_ws();
                                *item_start = Some(scanner.pos());
                            }
                            break;
                        }
                        if scanner.consume_byte(b']') {
                            let _ = stack.pop();
                            continue;
                        }
                        return Err(match scanner.peek_byte() {
                            None => scanner.syntax(SyntaxReason::UnexpectedEnd),
                            Some(_) => scanner.syntax(SyntaxReason::UnexpectedCharacter),
                        });
                    }
                    if scanner.consume_byte(b']') {
                        let _ = stack.pop();
                        continue;
                    }
                    *need_comma = true;
                    if depth == 1 && array_items_out.is_some() {
                        scanner.skip_ws();
                        *item_start = Some(scanner.pos());
                    }
                    break;
                }
                Some(Frame::Object {
                    mark,
                    need_comma,
                    member_record,
                }) => {
                    if let Some((k, start)) = member_record.take() {
                        if let Some(members) = members_out.as_deref_mut() {
                            members.push((k, start..scanner.pos()));
                        }
                    }
                    if *need_comma {
                        if !scanner.consume_byte(b',') {
                            if scanner.consume_byte(b'}') {
                                if let Some(Frame::Object { mark, .. }) = stack.pop() {
                                    keys.exit(mark);
                                }
                                continue;
                            }
                            return Err(match scanner.peek_byte() {
                                None => scanner.syntax(SyntaxReason::UnexpectedEnd),
                                Some(_) => scanner.syntax(SyntaxReason::UnexpectedCharacter),
                            });
                        }
                    } else if scanner.consume_byte(b'}') {
                        if let Some(Frame::Object { mark, .. }) = stack.pop() {
                            keys.exit(mark);
                        }
                        continue;
                    } else {
                        *need_comma = true;
                    }

                    scanner.skip_ws();
                    let key_offset = scanner.pos();
                    let span = scanner.scan_key_span(&mut keys.arena)?;
                    let key_str = keys.span_str(input, span);
                    let recorded_key = if depth == 1 && members_out.is_some() {
                        Some(key_str.to_owned())
                    } else {
                        None
                    };
                    let engine_written = is_engine_key(key_str);
                    if rule == TextRule::UserValue && engine_written {
                        return Err(StrictJsonError::EngineKey { offset: key_offset });
                    }
                    if engine_written && engine_key.is_none() {
                        engine_key = Some(EngineKeyFound {
                            key: key_str.to_owned(),
                            deepest_before: deepest,
                        });
                    }
                    if !keys.insert(mark, input, span) {
                        return Err(StrictJsonError::DuplicateKey { offset: key_offset });
                    }
                    if !scanner.consume_byte(b':') {
                        return Err(match scanner.peek_byte() {
                            None => scanner.syntax(SyntaxReason::UnexpectedEnd),
                            Some(_) => scanner.syntax(SyntaxReason::UnexpectedCharacter),
                        });
                    }
                    if let Some(k) = recorded_key {
                        scanner.skip_ws();
                        *member_record = Some((k, scanner.pos()));
                    }
                    break;
                }
            }
        }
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

// --- Streaming `std::io::Read` checker (bounded memory, SIMD chunk scan, KeyTracker) ---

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
    held: Vec<u8>,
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
            self.cursor = self.held.len();
            if !self.fill() {
                break;
            }
        }
        if self.ended && self.not_utf8_at.is_none() && self.checked < self.held.len() {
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
        let _dropped = self.held.drain(..keep_from);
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

    #[inline]
    fn peek_at(&mut self, ahead: usize) -> Option<u8> {
        while self.cursor + ahead >= self.held.len() {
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

    /// Scan a string over the stream's chunk buffer using `memchr2` + SWAR
    /// control-char checks. If `out` is `Some`, appends unescaped bytes to it.
    fn scan_string(&mut self, mut out: Option<&mut Vec<u8>>) -> Result<(), StrictJsonError> {
        let string_start = self.source.position();
        match self.peek() {
            Some(b'"') => self.source.advance(1),
            None => return Err(self.syntax(SyntaxReason::UnexpectedEnd)),
            Some(_) => return Err(self.syntax(SyntaxReason::UnexpectedCharacter)),
        }
        let mut ch_buf = [0u8; 4];
        loop {
            if self.source.cursor >= self.source.held.len() && !self.source.fill() {
                return Err(self.syntax(SyntaxReason::UnexpectedEnd));
            }
            let rest = &self.source.held[self.source.cursor..];
            match memchr::memchr2(b'"', b'\\', rest) {
                None => {
                    if let Some(ctrl) = first_control_byte(rest) {
                        self.source.advance(ctrl);
                        return Err(self.syntax(SyntaxReason::ControlCharacterInString));
                    }
                    if let Some(buf) = out.as_deref_mut() {
                        buf.extend_from_slice(rest);
                    }
                    let n = rest.len();
                    self.source.advance(n);
                }
                Some(idx) => {
                    let plain = &rest[..idx];
                    if let Some(ctrl) = first_control_byte(plain) {
                        self.source.advance(ctrl);
                        return Err(self.syntax(SyntaxReason::ControlCharacterInString));
                    }
                    if let Some(buf) = out.as_deref_mut() {
                        buf.extend_from_slice(plain);
                    }
                    let hit = rest[idx];
                    self.source.advance(idx + 1);
                    if hit == b'"' {
                        return Ok(());
                    }
                    let ch = self.escape(string_start)?;
                    if let Some(buf) = out.as_deref_mut() {
                        buf.extend_from_slice(ch.encode_utf8(&mut ch_buf).as_bytes());
                    }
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

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Expected {
        Accept,
        Refuse,
        RefuseDecidedDuplicateKey,
    }

    const DIFFERENTIAL: &[(&str, Expected)] = &[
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

    const STRING_VALUE_BYTES: usize = 1024 * 1024;
    const CHECK_OVERHEAD_BOUND_BYTES: isize = 4 * 1024;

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

    fn over_a_reader(bytes: &[u8], rule: TextRule, chunk: usize) -> Result<(), StrictJsonError> {
        match check_json_reader_with(Chunks { bytes, chunk }, rule) {
            Ok(()) => Ok(()),
            Err(ReaderCheckError::Refused(refused)) => Err(refused),
            Err(ReaderCheckError::Read(failure)) => panic!("a read failed: {failure}"),
        }
    }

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
}
