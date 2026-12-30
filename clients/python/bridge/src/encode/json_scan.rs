//! Streaming strict UTF-8 JSON scanner directly over `&[u8]`.
//!
//! Zero intermediate `serde_json::Value` or Python dict/list allocations:
//! - Validates UTF-8 up front using std's SIMD validator (exact byte offset).
//! - Unescaped JSON strings (the 99.9% fast path) are located with
//!   `memchr::memchr2(b'"', b'\\', ...)` and returned as zero-copy `Cow::Borrowed`.
//! - Escaped strings decode into a reusable scratch `Vec<u8>`, enforcing
//!   RFC 8259 escapes and rejecting lone UTF-16 surrogates.
//! - Numbers parse directly into `I64` / `U64` / `BigInt(&str)` / `Float(f64)`
//!   enforcing Python's `sys.get_int_max_str_digits()` digit bound.
//! - `skip_value` uses an explicit heap stack (no Rust recursion) and bounds
//!   nesting at `MAX_STORED_JSON_DEPTH = 300`, returning exact byte ranges for
//!   zero-copy union trials and `EncodedValue` capture.
//! - Never includes any part of the JSON input text in error messages.

use std::borrow::Cow;
use std::ops::Range;

use perennial_core::values::MAX_VALUE_JSON_DEPTH;

use super::blocks::{OutputBlocks, OverBound};
use super::text;

/// Maximum nesting depth of stored JSON (`core/model/src/core/codec/strict_read.rs`).
pub(super) const MAX_STORED_JSON_DEPTH: usize = 300;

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
    /// Python-style type name used in `WrongJsonKind` / `NoUnionBranch`.
    pub(super) const fn py_found_name(self, is_float: bool) -> &'static str {
        match self {
            Self::Null => "NoneType",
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

/// Parsed JSON number token (0 heap allocations).
#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) enum NumToken<'a> {
    I64(i64),
    U64(u64),
    BigInt(&'a str),
    Float(f64),
}

impl NumToken<'_> {
    pub(super) const fn py_found_name(&self) -> &'static str {
        match self {
            Self::I64(_) | Self::U64(_) | Self::BigInt(_) => "int",
            Self::Float(_) => "float",
        }
    }
}

/// Scanner syntax/bounds error. Never holds any bytes or text of the input.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ScanError {
    pub(super) detail: String,
}

impl ScanError {
    pub(super) fn new(detail: impl Into<String>) -> Self {
        Self {
            detail: detail.into(),
        }
    }
}

/// Zero-copy streaming JSON scanner over a validated UTF-8 byte slice.
pub(super) struct JsonScanner<'a> {
    bytes: &'a [u8],
    pos: usize,
    max_int_digits: usize,
}

impl<'a> JsonScanner<'a> {
    /// Create a scanner over an already UTF-8-validated byte slice.
    #[inline]
    pub(super) fn from_utf8_bytes(bytes: &'a [u8], max_int_digits: usize) -> Self {
        Self {
            bytes,
            pos: 0,
            max_int_digits,
        }
    }

    #[inline]
    pub(super) fn from_utf8_at(bytes: &'a [u8], pos: usize, max_int_digits: usize) -> Self {
        Self {
            bytes,
            pos,
            max_int_digits,
        }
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
    pub(super) fn bytes(&self) -> &'a [u8] {
        self.bytes
    }

    #[inline]
    pub(super) fn max_int_digits(&self) -> usize {
        self.max_int_digits
    }

    #[inline]
    pub(super) fn skip_ws(&mut self) {
        while let Some(&b) = self.bytes.get(self.pos) {
            if matches!(b, b' ' | b'\t' | b'\n' | b'\r') {
                self.pos += 1;
            } else {
                break;
            }
        }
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

    /// Require no trailing non-whitespace bytes after the root JSON value.
    pub(super) fn expect_eof(&mut self) -> Result<(), ScanError> {
        self.skip_ws();
        if self.pos == self.bytes.len() {
            Ok(())
        } else {
            Err(ScanError::new(format!("Extra data at byte {}", self.pos)))
        }
    }

    /// Peek the kind of the next JSON value without consuming it.
    #[inline]
    pub(super) fn peek_kind(&mut self) -> Result<JsonKind, ScanError> {
        match self.peek_byte() {
            Some(b'n') => Ok(JsonKind::Null),
            Some(b't' | b'f') => Ok(JsonKind::Bool),
            Some(b'-') => {
                if self.bytes[self.pos..].starts_with(b"-Infinity") {
                    Err(ScanError::new(
                        "Non-standard JSON constant is not allowed: -Infinity",
                    ))
                } else {
                    Ok(JsonKind::Number)
                }
            }
            Some(b'0'..=b'9') => Ok(JsonKind::Number),
            Some(b'"') => Ok(JsonKind::String),
            Some(b'[') => Ok(JsonKind::Array),
            Some(b'{') => Ok(JsonKind::Object),
            Some(b'N') if self.bytes[self.pos..].starts_with(b"NaN") => Err(ScanError::new(
                "Non-standard JSON constant is not allowed: NaN",
            )),
            Some(b'I') if self.bytes[self.pos..].starts_with(b"Infinity") => Err(ScanError::new(
                "Non-standard JSON constant is not allowed: Infinity",
            )),
            Some(_) => Err(ScanError::new(format!(
                "Expecting value at byte {}",
                self.pos
            ))),
            None => Err(ScanError::new(format!(
                "Unexpected end of JSON at byte {}",
                self.pos
            ))),
        }
    }

    #[inline]
    pub(super) fn scan_null(&mut self) -> Result<(), ScanError> {
        self.skip_ws();
        if self.bytes.get(self.pos..self.pos + 4) == Some(b"null") {
            self.pos += 4;
            Ok(())
        } else {
            Err(ScanError::new(format!(
                "Expecting null at byte {}",
                self.pos
            )))
        }
    }

    #[inline]
    pub(super) fn scan_bool(&mut self) -> Result<bool, ScanError> {
        self.skip_ws();
        if self.bytes.get(self.pos..self.pos + 4) == Some(b"true") {
            self.pos += 4;
            Ok(true)
        } else if self.bytes.get(self.pos..self.pos + 5) == Some(b"false") {
            self.pos += 5;
            Ok(false)
        } else {
            Err(ScanError::new(format!(
                "Expecting boolean at byte {}",
                self.pos
            )))
        }
    }

    /// Scan a JSON string. If the string contains no backslash escapes (99.9%
    /// fast path), returns `Cow::Borrowed` directly into `self.bytes` with zero
    /// allocations and zero copies! Uses `memchr2` SIMD scan.
    #[inline]
    pub(super) fn scan_str<'s>(
        &mut self,
        scratch: &'s mut Vec<u8>,
    ) -> Result<Cow<'a, str>, ScanError>
    where
        'a: 's,
    {
        self.skip_ws();
        if self.bytes.get(self.pos) != Some(&b'"') {
            return Err(ScanError::new(format!(
                "Expecting string at byte {}",
                self.pos
            )));
        }
        let start = self.pos + 1;
        let rest = &self.bytes[start..];
        let Some(hit) = memchr::memchr2(b'"', b'\\', rest) else {
            return Err(ScanError::new(format!(
                "Unterminated string starting at byte {}",
                self.pos
            )));
        };
        if rest[hit] == b'"' {
            // Fast path: verify no unescaped control bytes (0x00..=0x1F) in slice.
            let slice = &rest[..hit];
            if !has_control_byte(slice) {
                self.pos = start + hit + 1;
                // SAFETY: `self.bytes` is valid UTF-8 and both `start` and `start + hit`
                // lie on ASCII `"` boundaries, so `slice` is valid UTF-8.
                let text = std::str::from_utf8(slice).map_err(|e| {
                    ScanError::new(format!("invalid UTF-8 at byte {}", e.valid_up_to()))
                })?;
                return Ok(Cow::Borrowed(text));
            }
            return Err(ScanError::new(format!(
                "Invalid control character in string starting at byte {}",
                self.pos
            )));
        }
        self.scan_str_escaped(start, hit, scratch)
    }

    #[cold]
    #[inline(never)]
    fn scan_str_escaped<'s>(
        &mut self,
        start: usize,
        first_escape_rel: usize,
        scratch: &'s mut Vec<u8>,
    ) -> Result<Cow<'a, str>, ScanError>
    where
        'a: 's,
    {
        scratch.clear();
        let initial = &self.bytes[start..start + first_escape_rel];
        if has_control_byte(initial) {
            return Err(ScanError::new(format!(
                "Invalid control character in string starting at byte {}",
                self.pos
            )));
        }
        scratch.extend_from_slice(initial);
        let mut i = start + first_escape_rel;
        let len = self.bytes.len();
        while i < len {
            let b = self.bytes[i];
            if b == b'"' {
                self.pos = i + 1;
                let s = std::str::from_utf8(scratch)
                    .map_err(|_| ScanError::new("Invalid UTF-8 in escaped string"))?;
                return Ok(Cow::Owned(s.to_owned()));
            }
            if b < 0x20 {
                return Err(ScanError::new(format!(
                    "Invalid control character at byte {i}"
                )));
            }
            if b != b'\\' {
                let tail = &self.bytes[i..];
                let Some(next_hit) = memchr::memchr2(b'"', b'\\', tail) else {
                    return Err(ScanError::new(format!(
                        "Unterminated string starting at byte {}",
                        self.pos
                    )));
                };
                let run = &tail[..next_hit];
                if has_control_byte(run) {
                    return Err(ScanError::new(format!(
                        "Invalid control character in string at byte {i}"
                    )));
                }
                scratch.extend_from_slice(run);
                i += next_hit;
                continue;
            }
            // Escape sequence after `\`.
            i += 1;
            let Some(&esc) = self.bytes.get(i) else {
                return Err(ScanError::new(format!("Unterminated escape at byte {i}")));
            };
            i += 1;
            match esc {
                b'"' => scratch.push(b'"'),
                b'\\' => scratch.push(b'\\'),
                b'/' => scratch.push(b'/'),
                b'b' => scratch.push(0x08),
                b'f' => scratch.push(0x0c),
                b'n' => scratch.push(b'\n'),
                b'r' => scratch.push(b'\r'),
                b't' => scratch.push(b'\t'),
                b'u' => {
                    let code = parse_hex4(self.bytes, i)?;
                    i += 4;
                    let ch = if (0xD800..=0xDBFF).contains(&code) {
                        // High surrogate: must be followed by \uDC00..\uDFFF.
                        if self.bytes.get(i..i + 2) != Some(b"\\u") {
                            return Err(ScanError::new("JSON string holds a lone surrogate"));
                        }
                        let low = parse_hex4(self.bytes, i + 2)?;
                        if !(0xDC00..=0xDFFF).contains(&low) {
                            return Err(ScanError::new("JSON string holds a lone surrogate"));
                        }
                        i += 6;
                        let combined = 0x10000
                            + ((u32::from(code) - 0xD800) << 10)
                            + (u32::from(low) - 0xDC00);
                        char::from_u32(combined)
                            .ok_or_else(|| ScanError::new("JSON string holds a lone surrogate"))?
                    } else if (0xDC00..=0xDFFF).contains(&code) {
                        return Err(ScanError::new("JSON string holds a lone surrogate"));
                    } else {
                        char::from_u32(u32::from(code))
                            .ok_or_else(|| ScanError::new("JSON string holds a lone surrogate"))?
                    };
                    let mut utf8 = [0u8; 4];
                    scratch.extend_from_slice(ch.encode_utf8(&mut utf8).as_bytes());
                }
                _ => {
                    return Err(ScanError::new(format!(
                        "Invalid \\escape at byte {}",
                        i - 1
                    )));
                }
            }
        }
        Err(ScanError::new(format!(
            "Unterminated string starting at byte {}",
            self.pos
        )))
    }

    /// Scan a JSON number directly into `NumToken` with zero allocations.
    #[inline]
    pub(super) fn scan_number(&mut self) -> Result<NumToken<'a>, ScanError> {
        self.skip_ws();
        let start = self.pos;
        let bytes = self.bytes;
        let len = bytes.len();
        let mut i = start;

        let negative = i < len && bytes[i] == b'-';
        if negative {
            i += 1;
        }
        if i >= len {
            return Err(ScanError::new(format!("Invalid number at byte {start}")));
        }
        let int_start = i;
        if bytes[i] == b'0' {
            i += 1;
            if i < len && bytes[i].is_ascii_digit() {
                return Err(ScanError::new(format!(
                    "Leading zero in number at byte {start}"
                )));
            }
        } else if bytes[i].is_ascii_digit() {
            i += 1;
            while i < len && bytes[i].is_ascii_digit() {
                i += 1;
            }
        } else {
            return Err(ScanError::new(format!("Invalid number at byte {start}")));
        }
        let int_digits = i - int_start;

        let mut is_float = false;
        if i < len && bytes[i] == b'.' {
            is_float = true;
            i += 1;
            let frac_start = i;
            while i < len && bytes[i].is_ascii_digit() {
                i += 1;
            }
            if i == frac_start {
                return Err(ScanError::new(format!(
                    "Missing fractional digits at byte {start}"
                )));
            }
        }
        if i < len && (bytes[i] == b'e' || bytes[i] == b'E') {
            is_float = true;
            i += 1;
            if i < len && (bytes[i] == b'+' || bytes[i] == b'-') {
                i += 1;
            }
            let exp_start = i;
            while i < len && bytes[i].is_ascii_digit() {
                i += 1;
            }
            if i == exp_start {
                return Err(ScanError::new(format!(
                    "Missing exponent digits at byte {start}"
                )));
            }
        }

        let lexeme_bytes = &bytes[start..i];
        let lexeme = std::str::from_utf8(lexeme_bytes)
            .map_err(|_| ScanError::new("Invalid UTF-8 in number"))?;
        self.pos = i;

        if is_float {
            let f = lexeme
                .parse::<f64>()
                .map_err(|_| ScanError::new(format!("Invalid float at byte {start}")))?;
            if !f.is_finite() {
                return Err(ScanError::new(
                    "JSON number is outside the finite binary64 range",
                ));
            }
            return Ok(NumToken::Float(f));
        }

        if self.max_int_digits > 0 && int_digits > self.max_int_digits {
            return Err(ScanError::new(format!(
                "JSON integer at byte {start} has more than {} digits",
                self.max_int_digits
            )));
        }

        // Fast integer parse without calling generic str::parse when <= 18 digits.
        if int_digits <= 18 {
            let mut acc: u64 = 0;
            for &d in &bytes[int_start..i] {
                acc = acc * 10 + u64::from(d - b'0');
            }
            if negative {
                return Ok(NumToken::I64(-(acc as i64)));
            }
            return Ok(NumToken::I64(acc as i64));
        }
        if negative {
            if let Ok(v) = lexeme.parse::<i64>() {
                return Ok(NumToken::I64(v));
            }
        } else if let Ok(v) = lexeme.parse::<i64>() {
            return Ok(NumToken::I64(v));
        } else if let Ok(v) = lexeme.parse::<u64>() {
            return Ok(NumToken::U64(v));
        }
        Ok(NumToken::BigInt(lexeme))
    }

    /// Validate and skip one complete JSON value starting at the current
    /// position, returning its exact `[start..end)` byte range in `self.bytes`.
    /// Uses an explicit stack (no recursion), enforcing `max_depth`.
    pub(super) fn skip_value(&mut self, max_depth: usize) -> Result<Range<usize>, ScanError> {
        self.skip_ws();
        let start = self.pos;
        let mut stack: Vec<SkipContainer> = Vec::new();
        let mut scratch = Vec::new();

        loop {
            match self.peek_kind()? {
                JsonKind::Null => self.scan_null()?,
                JsonKind::Bool => {
                    let _ = self.scan_bool()?;
                }
                JsonKind::Number => {
                    let _ = self.scan_number()?;
                }
                JsonKind::String => {
                    let _ = self.scan_str(&mut scratch)?;
                }
                JsonKind::Array => {
                    if stack.len() >= max_depth {
                        return Err(ScanError::new(format!(
                            "JSON nesting depth exceeds {max_depth}"
                        )));
                    }
                    self.pos += 1;
                    if self.consume_byte(b']') {
                        // empty array, done with this value
                    } else {
                        stack.push(SkipContainer::Array);
                        continue;
                    }
                }
                JsonKind::Object => {
                    if stack.len() >= max_depth {
                        return Err(ScanError::new(format!(
                            "JSON nesting depth exceeds {max_depth}"
                        )));
                    }
                    self.pos += 1;
                    if self.consume_byte(b'}') {
                        // empty object, done with this value
                    } else {
                        let _ = self.scan_str(&mut scratch)?;
                        if !self.consume_byte(b':') {
                            return Err(ScanError::new(format!(
                                "Expecting ':' at byte {}",
                                self.pos
                            )));
                        }
                        stack.push(SkipContainer::Object);
                        continue;
                    }
                }
            }

            // Completed one value: pop containers or advance to next sibling.
            loop {
                let Some(top) = stack.last() else {
                    return Ok(start..self.pos);
                };
                match top {
                    SkipContainer::Array => {
                        if self.consume_byte(b',') {
                            break;
                        }
                        if self.consume_byte(b']') {
                            let _ = stack.pop();
                            continue;
                        }
                        return Err(ScanError::new(format!(
                            "Expecting ',' or ']' at byte {}",
                            self.pos
                        )));
                    }
                    SkipContainer::Object => {
                        if self.consume_byte(b',') {
                            let _ = self.scan_str(&mut scratch)?;
                            if !self.consume_byte(b':') {
                                return Err(ScanError::new(format!(
                                    "Expecting ':' at byte {}",
                                    self.pos
                                )));
                            }
                            break;
                        }
                        if self.consume_byte(b'}') {
                            let _ = stack.pop();
                            continue;
                        }
                        return Err(ScanError::new(format!(
                            "Expecting ',' or '}}' at byte {}",
                            self.pos
                        )));
                    }
                }
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SkipContainer {
    Array,
    Object,
}

/// Error returned while streaming-canonicalizing an `EncodedValue`'s JSON text
/// straight into `OutputBlocks`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum CanonicalizeError {
    OverBound,
    DepthExceeded,
    NotFiniteFloat,
    InvalidJson(String),
}

impl From<OverBound> for CanonicalizeError {
    fn from(_: OverBound) -> Self {
        Self::OverBound
    }
}

impl From<ScanError> for CanonicalizeError {
    fn from(err: ScanError) -> Self {
        Self::InvalidJson(err.detail)
    }
}

/// Parse UTF-8 JSON bytes and stream canonical compact JSON (matching Python
/// `json.dumps(..., ensure_ascii=False, separators=(',', ':'), allow_nan=False)`)
/// straight into `out` with zero intermediate Python/serde trees.
/// Used when encoding an `EncodedValue`.
pub(super) fn canonicalize_json_into(
    raw: &str,
    out: &mut OutputBlocks,
    base_depth: usize,
    max_int_digits: usize,
) -> Result<(), CanonicalizeError> {
    let mut scanner = JsonScanner::from_utf8_bytes(raw.as_bytes(), max_int_digits);
    let mut stack: Vec<SkipContainer> = Vec::new();
    let mut scratch = Vec::new();

    loop {
        if base_depth + stack.len() > MAX_VALUE_JSON_DEPTH {
            return Err(CanonicalizeError::DepthExceeded);
        }
        match scanner.peek_kind()? {
            JsonKind::Null => {
                scanner.scan_null()?;
                out.push(b"null")?;
            }
            JsonKind::Bool => {
                let b = scanner.scan_bool()?;
                text::push_bool(out, b)?;
            }
            JsonKind::Number => match scanner.scan_number()? {
                NumToken::I64(v) => text::push_i64(out, v)?,
                NumToken::U64(v) => text::push_u64(out, v)?,
                NumToken::BigInt(s) => out.push(s.as_bytes())?,
                NumToken::Float(f) => match text::push_float(out, f) {
                    Ok(()) => {}
                    Err(text::FloatStop::NotFinite(_)) => {
                        return Err(CanonicalizeError::NotFiniteFloat)
                    }
                    Err(text::FloatStop::OverBound(_)) => return Err(CanonicalizeError::OverBound),
                },
            },
            JsonKind::String => {
                let s = scanner.scan_str(&mut scratch)?;
                text::push_json_str(out, &s)?;
            }
            JsonKind::Array => {
                if base_depth + stack.len() >= MAX_VALUE_JSON_DEPTH {
                    return Err(CanonicalizeError::DepthExceeded);
                }
                scanner.pos += 1;
                out.push_byte(b'[')?;
                if scanner.consume_byte(b']') {
                    out.push_byte(b']')?;
                } else {
                    stack.push(SkipContainer::Array);
                    continue;
                }
            }
            JsonKind::Object => {
                if base_depth + stack.len() >= MAX_VALUE_JSON_DEPTH {
                    return Err(CanonicalizeError::DepthExceeded);
                }
                scanner.pos += 1;
                out.push_byte(b'{')?;
                if scanner.consume_byte(b'}') {
                    out.push_byte(b'}')?;
                } else {
                    let key = scanner.scan_str(&mut scratch)?;
                    if !scanner.consume_byte(b':') {
                        return Err(CanonicalizeError::InvalidJson(format!(
                            "Expecting ':' at byte {}",
                            scanner.pos
                        )));
                    }
                    text::push_json_str(out, &key)?;
                    out.push_byte(b':')?;
                    stack.push(SkipContainer::Object);
                    continue;
                }
            }
        }

        loop {
            let Some(top) = stack.last() else {
                scanner.expect_eof()?;
                return Ok(());
            };
            match top {
                SkipContainer::Array => {
                    if scanner.consume_byte(b',') {
                        out.push_byte(b',')?;
                        break;
                    }
                    if scanner.consume_byte(b']') {
                        out.push_byte(b']')?;
                        let _ = stack.pop();
                        continue;
                    }
                    return Err(CanonicalizeError::InvalidJson(format!(
                        "Expecting ',' or ']' at byte {}",
                        scanner.pos
                    )));
                }
                SkipContainer::Object => {
                    if scanner.consume_byte(b',') {
                        out.push_byte(b',')?;
                        let key = scanner.scan_str(&mut scratch)?;
                        if !scanner.consume_byte(b':') {
                            return Err(CanonicalizeError::InvalidJson(format!(
                                "Expecting ':' at byte {}",
                                scanner.pos
                            )));
                        }
                        text::push_json_str(out, &key)?;
                        out.push_byte(b':')?;
                        break;
                    }
                    if scanner.consume_byte(b'}') {
                        out.push_byte(b'}')?;
                        let _ = stack.pop();
                        continue;
                    }
                    return Err(CanonicalizeError::InvalidJson(format!(
                        "Expecting ',' or '}}' at byte {}",
                        scanner.pos
                    )));
                }
            }
        }
    }
}

#[inline]
fn has_control_byte(slice: &[u8]) -> bool {
    // Fast word-at-a-time or simple byte scan (LLVM auto-vectorizes this loop on ARM64/x86_64).
    slice.iter().any(|&b| b < 0x20)
}

fn parse_hex4(bytes: &[u8], offset: usize) -> Result<u16, ScanError> {
    let Some(slice) = bytes.get(offset..offset + 4) else {
        return Err(ScanError::new(format!(
            "Truncated \\uXXXX escape at byte {offset}"
        )));
    };
    let mut val: u16 = 0;
    for &b in slice {
        let digit = match b {
            b'0'..=b'9' => u16::from(b - b'0'),
            b'a'..=b'f' => u16::from(b - b'a' + 10),
            b'A'..=b'F' => u16::from(b - b'A' + 10),
            _ => {
                return Err(ScanError::new(format!(
                    "Invalid hex digit in \\uXXXX escape at byte {offset}"
                )));
            }
        };
        val = (val << 4) | digit;
    }
    Ok(val)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fast_borrowed_string_and_escaped_surrogate_pair() {
        let mut scratch = Vec::new();
        let mut s = JsonScanner::from_utf8_bytes(br#""hello world" "a\nb\uD83D\uDE00""#, 4300);
        let first = s.scan_str(&mut scratch).expect("first str");
        assert!(matches!(first, Cow::Borrowed("hello world")));
        let second = s.scan_str(&mut scratch).expect("second str");
        assert_eq!(second.as_ref(), "a\nb😀");
    }

    #[test]
    fn lone_surrogate_is_refused() {
        let mut scratch = Vec::new();
        let mut s = JsonScanner::from_utf8_bytes(br#""\uD800""#, 4300);
        assert!(s.scan_str(&mut scratch).is_err());
        let mut s2 = JsonScanner::from_utf8_bytes(br#""\uDFFF""#, 4300);
        assert!(s2.scan_str(&mut scratch).is_err());
    }

    #[test]
    fn skip_value_bounds_depth_without_stack_overflow() {
        let deep = format!("{}{}", "[".repeat(500), "]".repeat(500));
        let mut s = JsonScanner::from_utf8_bytes(deep.as_bytes(), 4300);
        assert!(s.skip_value(MAX_STORED_JSON_DEPTH).is_err());

        let ok = format!(
            "{}{}",
            "[".repeat(MAX_STORED_JSON_DEPTH),
            "]".repeat(MAX_STORED_JSON_DEPTH)
        );
        let mut s_ok = JsonScanner::from_utf8_bytes(ok.as_bytes(), 4300);
        let range = s_ok.skip_value(MAX_STORED_JSON_DEPTH).expect("fits");
        assert_eq!(range, 0..ok.len());
    }

    #[test]
    fn canonicalize_compacts_and_formats_floats() {
        let mut out = OutputBlocks::new(usize::MAX);
        canonicalize_json_into(
            r#" { "a" : 1.00 , "b" : [ true , 1e-5 ] } "#,
            &mut out,
            0,
            4300,
        )
        .expect("canonicalizes");
        assert_eq!(
            String::from_utf8(out.into_bytes()).expect("utf8"),
            r#"{"a":1.0,"b":[true,1e-05]}"#
        );
    }
}
