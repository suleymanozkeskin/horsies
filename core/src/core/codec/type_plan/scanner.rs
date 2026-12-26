//! Zero-copy streaming strict UTF-8 JSON scanner for `core::codec::type_plan`.
//!
//! Enforces every rule of `core::codec::strict_read`:
//! - Valid UTF-8, no BOM, RFC 8259 grammar, no trailing bytes.
//! - Rejects `NaN`, `Infinity`, `-Infinity` (`NonStandardConstant`).
//! - Rejects integers with > `MAX_INT_DIGITS` (4300) digits (`IntegerTooLong`).
//! - Rejects floats outside finite binary64 (`NonFiniteFloat`).
//! - Rejects lone UTF-16 surrogates (`LoneSurrogate`).
//! - Tracks exact byte slices (`offset..end`) for every scanned number and
//!   container so the byte checker can report `JsonParseHazard` locations.
//! - Uses `memchr::memchr2` for SIMD unescaped string scanning (`Cow::Borrowed`).

use std::borrow::Cow;
use std::ops::Range;

use crate::core::codec::strict_read::MAX_INT_DIGITS;

/// Kind of the next JSON token.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum JsonKind {
    Null,
    Bool,
    Number,
    String,
    Array,
    Object,
}

impl JsonKind {
    pub(crate) const fn found_name(self, is_float: bool) -> &'static str {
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
#[derive(Debug, Clone, Copy)]
pub(crate) struct ScannedNumber<'a> {
    pub(crate) range: Range<usize>,
    pub(crate) lexeme: &'a str,
    pub(crate) kind: NumKind<'a>,
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum NumKind<'a> {
    I64(i64),
    U64(u64),
    BigInt(&'a str),
    Float(f64),
}

impl NumKind<'_> {
    pub(crate) const fn is_float(&self) -> bool {
        matches!(self, Self::Float(_))
    }

    pub(crate) const fn found_name(&self) -> &'static str {
        if self.is_float() {
            "float"
        } else {
            "int"
        }
    }
}

/// Specific strict JSON scan failure (never embeds any input bytes/text).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ScanFailure {
    Syntax(String),
    NonStandardConstant(&'static str),
    IntegerTooLong { offset: usize },
    NonFiniteFloat { offset: usize },
    LoneSurrogate { offset: usize },
    TooDeep { limit: usize },
}

pub(crate) struct ByteScanner<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> ByteScanner<'a> {
    #[inline]
    pub(crate) fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, pos: 0 }
    }

    #[inline]
    pub(crate) fn from_pos(bytes: &'a [u8], pos: usize) -> Self {
        Self { bytes, pos }
    }

    #[inline]
    pub(crate) fn bytes(&self) -> &'a [u8] {
        self.bytes
    }

    #[inline]
    pub(crate) fn pos(&self) -> usize {
        self.pos
    }

    #[inline]
    pub(crate) fn set_pos(&mut self, pos: usize) {
        self.pos = pos;
    }

    #[inline]
    pub(crate) fn skip_ws(&mut self) {
        while let Some(&b) = self.bytes.get(self.pos) {
            if matches!(b, b' ' | b'\t' | b'\n' | b'\r') {
                self.pos += 1;
            } else {
                break;
            }
        }
    }

    #[inline]
    pub(crate) fn peek_byte(&mut self) -> Option<u8> {
        self.skip_ws();
        self.bytes.get(self.pos).copied()
    }

    #[inline]
    pub(crate) fn consume_byte(&mut self, expected: u8) -> bool {
        self.skip_ws();
        if self.bytes.get(self.pos) == Some(&expected) {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    pub(crate) fn expect_eof(&mut self) -> Result<(), ScanFailure> {
        self.skip_ws();
        if self.pos == self.bytes.len() {
            Ok(())
        } else {
            Err(ScanFailure::Syntax(format!(
                "JSON parse failed at byte {}: data after the value",
                self.pos
            )))
        }
    }

    #[inline]
    pub(crate) fn peek_kind(&mut self) -> Result<JsonKind, ScanFailure> {
        match self.peek_byte() {
            Some(b'n') => Ok(JsonKind::Null),
            Some(b't' | b'f') => Ok(JsonKind::Bool),
            Some(b'-') => {
                if self.bytes.get(self.pos..self.pos + 9) == Some(b"-Infinity") {
                    return Err(ScanFailure::NonStandardConstant("-Infinity"));
                }
                Ok(JsonKind::Number)
            }
            Some(b'0'..=b'9') => Ok(JsonKind::Number),
            Some(b'"') => Ok(JsonKind::String),
            Some(b'[') => Ok(JsonKind::Array),
            Some(b'{') => Ok(JsonKind::Object),
            Some(b'N') if self.bytes.get(self.pos..self.pos + 3) == Some(b"NaN") => {
                Err(ScanFailure::NonStandardConstant("NaN"))
            }
            Some(b'I') if self.bytes.get(self.pos..self.pos + 8) == Some(b"Infinity") => {
                Err(ScanFailure::NonStandardConstant("Infinity"))
            }
            Some(_) => Err(ScanFailure::Syntax(format!(
                "JSON parse failed at byte {}: a character that cannot start or continue a value",
                self.pos
            ))),
            None => Err(ScanFailure::Syntax(format!(
                "JSON parse failed at byte {}: the text ends inside a value",
                self.pos
            ))),
        }
    }

    #[inline]
    pub(crate) fn scan_null(&mut self) -> Result<(), ScanFailure> {
        self.skip_ws();
        if self.bytes.get(self.pos..self.pos + 4) == Some(b"null") {
            self.pos += 4;
            Ok(())
        } else {
            Err(ScanFailure::Syntax(format!(
                "JSON parse failed at byte {}: expected null",
                self.pos
            )))
        }
    }

    #[inline]
    pub(crate) fn scan_bool(&mut self) -> Result<bool, ScanFailure> {
        self.skip_ws();
        if self.bytes.get(self.pos..self.pos + 4) == Some(b"true") {
            self.pos += 4;
            Ok(true)
        } else if self.bytes.get(self.pos..self.pos + 5) == Some(b"false") {
            self.pos += 5;
            Ok(false)
        } else {
            Err(ScanFailure::Syntax(format!(
                "JSON parse failed at byte {}: expected boolean",
                self.pos
            )))
        }
    }

    /// Zero-copy string scan using `memchr2` SIMD for the unescaped fast path.
    #[inline]
    pub(crate) fn scan_str<'s>(
        &mut self,
        scratch: &'s mut Vec<u8>,
    ) -> Result<Cow<'a, str>, ScanFailure>
    where
        'a: 's,
    {
        self.skip_ws();
        if self.bytes.get(self.pos) != Some(&b'"') {
            return Err(ScanFailure::Syntax(format!(
                "JSON parse failed at byte {}: expected string",
                self.pos
            )));
        }
        let start = self.pos + 1;
        let rest = &self.bytes[start..];
        let Some(hit) = memchr::memchr2(b'"', b'\\', rest) else {
            return Err(ScanFailure::Syntax(format!(
                "JSON parse failed at byte {}: unterminated string",
                self.pos
            )));
        };
        if rest[hit] == b'"' {
            let slice = &rest[..hit];
            if slice.iter().any(|&b| b < 0x20) {
                return Err(ScanFailure::Syntax(format!(
                    "JSON parse failed at byte {}: a control character inside a string",
                    self.pos
                )));
            }
            self.pos = start + hit + 1;
            let text = std::str::from_utf8(slice)
                .map_err(|e| ScanFailure::Syntax(format!("not UTF-8 at {}", e.valid_up_to())))?;
            return Ok(Cow::Borrowed(text));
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
    ) -> Result<Cow<'a, str>, ScanFailure>
    where
        'a: 's,
    {
        let str_open = self.pos;
        scratch.clear();
        let initial = &self.bytes[start..start + first_escape_rel];
        if initial.iter().any(|&b| b < 0x20) {
            return Err(ScanFailure::Syntax(format!(
                "JSON parse failed at byte {str_open}: a control character inside a string"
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
                    .map_err(|_| ScanFailure::Syntax("invalid UTF-8 in escaped string".to_owned()))?;
                return Ok(Cow::Owned(s.to_owned()));
            }
            if b < 0x20 {
                return Err(ScanFailure::Syntax(format!(
                    "JSON parse failed at byte {i}: a control character inside a string"
                )));
            }
            if b != b'\\' {
                let tail = &self.bytes[i..];
                let Some(next_hit) = memchr::memchr2(b'"', b'\\', tail) else {
                    return Err(ScanFailure::Syntax(format!(
                        "JSON parse failed at byte {str_open}: unterminated string"
                    )));
                };
                let run = &tail[..next_hit];
                if run.iter().any(|&c| c < 0x20) {
                    return Err(ScanFailure::Syntax(format!(
                        "JSON parse failed at byte {i}: a control character inside a string"
                    )));
                }
                scratch.extend_from_slice(run);
                i += next_hit;
                continue;
            }
            i += 1;
            let Some(&esc) = self.bytes.get(i) else {
                return Err(ScanFailure::Syntax(format!(
                    "JSON parse failed at byte {i}: an invalid escape in a string"
                )));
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
                        if self.bytes.get(i..i + 2) != Some(b"\\u") {
                            return Err(ScanFailure::LoneSurrogate { offset: str_open });
                        }
                        let low = parse_hex4(self.bytes, i + 2)?;
                        if !(0xDC00..=0xDFFF).contains(&low) {
                            return Err(ScanFailure::LoneSurrogate { offset: str_open });
                        }
                        i += 6;
                        let combined = 0x10000
                            + ((u32::from(code) - 0xD800) << 10)
                            + (u32::from(low) - 0xDC00);
                        char::from_u32(combined)
                            .ok_or(ScanFailure::LoneSurrogate { offset: str_open })?
                    } else if (0xDC00..=0xDFFF).contains(&code) {
                        return Err(ScanFailure::LoneSurrogate { offset: str_open });
                    } else {
                        char::from_u32(u32::from(code))
                            .ok_or(ScanFailure::LoneSurrogate { offset: str_open })?
                    };
                    let mut utf8 = [0u8; 4];
                    scratch.extend_from_slice(ch.encode_utf8(&mut utf8).as_bytes());
                }
                _ => {
                    return Err(ScanFailure::Syntax(format!(
                        "JSON parse failed at byte {}: an invalid escape in a string",
                        i - 1
                    )));
                }
            }
        }
        Err(ScanFailure::Syntax(format!(
            "JSON parse failed at byte {str_open}: unterminated string"
        )))
    }

    /// Scan one JSON number with strict RFC 8259 grammar, `MAX_INT_DIGITS`
    /// cap, and finite binary64 float validation.
    #[inline]
    pub(crate) fn scan_number(&mut self) -> Result<ScannedNumber<'a>, ScanFailure> {
        self.skip_ws();
        let start = self.pos;
        let bytes = self.bytes;
        let len = bytes.len();
        let mut i = start;

        let negative = i < len && bytes[i] == b'-';
        if negative {
            if bytes.get(start..start + 9) == Some(b"-Infinity") {
                return Err(ScanFailure::NonStandardConstant("-Infinity"));
            }
            i += 1;
        }
        if i >= len {
            return Err(ScanFailure::Syntax(format!(
                "JSON parse failed at byte {start}: an invalid number"
            )));
        }
        let int_start = i;
        if bytes[i] == b'0' {
            i += 1;
            if i < len && bytes[i].is_ascii_digit() {
                return Err(ScanFailure::Syntax(format!(
                    "JSON parse failed at byte {start}: an invalid number"
                )));
            }
        } else if bytes[i].is_ascii_digit() {
            i += 1;
            while i < len && bytes[i].is_ascii_digit() {
                i += 1;
            }
        } else {
            return Err(ScanFailure::Syntax(format!(
                "JSON parse failed at byte {start}: an invalid number"
            )));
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
                return Err(ScanFailure::Syntax(format!(
                    "JSON parse failed at byte {start}: an invalid number"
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
                return Err(ScanFailure::Syntax(format!(
                    "JSON parse failed at byte {start}: an invalid number"
                )));
            }
        }

        let lexeme = std::str::from_utf8(&bytes[start..i])
            .map_err(|_| ScanFailure::Syntax(format!("JSON parse failed at byte {start}")))?;
        self.pos = i;

        if is_float {
            let f = lexeme.parse::<f64>().map_err(|_| {
                ScanFailure::Syntax(format!(
                    "JSON parse failed at byte {start}: an invalid number"
                ))
            })?;
            if !f.is_finite() {
                return Err(ScanFailure::NonFiniteFloat { offset: start });
            }
            return Ok(ScannedNumber {
                range: start..i,
                lexeme,
                kind: NumKind::Float(f),
            });
        }

        if int_digits > MAX_INT_DIGITS {
            return Err(ScanFailure::IntegerTooLong { offset: start });
        }

        if int_digits <= 18 {
            let mut acc: u64 = 0;
            for &d in &bytes[int_start..i] {
                acc = acc * 10 + u64::from(d - b'0');
            }
            let val = if negative { -(acc as i64) } else { acc as i64 };
            return Ok(ScannedNumber {
                range: start..i,
                lexeme,
                kind: NumKind::I64(val),
            });
        }
        if negative {
            if let Ok(v) = lexeme.parse::<i64>() {
                return Ok(ScannedNumber {
                    range: start..i,
                    lexeme,
                    kind: NumKind::I64(v),
                });
            }
        } else if let Ok(v) = lexeme.parse::<i64>() {
            return Ok(ScannedNumber {
                range: start..i,
                lexeme,
                kind: NumKind::I64(v),
            });
        } else if let Ok(v) = lexeme.parse::<u64>() {
            return Ok(ScannedNumber {
                range: start..i,
                lexeme,
                kind: NumKind::U64(v),
            });
        }
        Ok(ScannedNumber {
            range: start..i,
            lexeme,
            kind: NumKind::BigInt(lexeme),
        })
    }

    /// Skip one complete JSON value with explicit heap stack (no recursion),
    /// returning its `[start..end)` range. Enforces syntax & `max_depth`.
    pub(crate) fn skip_value(&mut self, max_depth: usize) -> Result<Range<usize>, ScanFailure> {
        #[derive(Clone, Copy)]
        enum C {
            Arr,
            Obj,
        }
        self.skip_ws();
        let start = self.pos;
        let mut stack: Vec<C> = Vec::new();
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
                        return Err(ScanFailure::TooDeep { limit: max_depth });
                    }
                    self.pos += 1;
                    if !self.consume_byte(b']') {
                        stack.push(C::Arr);
                        continue;
                    }
                }
                JsonKind::Object => {
                    if stack.len() >= max_depth {
                        return Err(ScanFailure::TooDeep { limit: max_depth });
                    }
                    self.pos += 1;
                    if !self.consume_byte(b'}') {
                        let _ = self.scan_str(&mut scratch)?;
                        if !self.consume_byte(b':') {
                            return Err(ScanFailure::Syntax(format!(
                                "JSON parse failed at byte {}: expected ':'",
                                self.pos
                            )));
                        }
                        stack.push(C::Obj);
                        continue;
                    }
                }
            }

            loop {
                let Some(&top) = stack.last() else {
                    return Ok(start..self.pos);
                };
                match top {
                    C::Arr => {
                        if self.consume_byte(b',') {
                            break;
                        }
                        if self.consume_byte(b']') {
                            let _ = stack.pop();
                            continue;
                        }
                        return Err(ScanFailure::Syntax(format!(
                            "JSON parse failed at byte {}: expected ',' or ']'",
                            self.pos
                        )));
                    }
                    C::Obj => {
                        if self.consume_byte(b',') {
                            let _ = self.scan_str(&mut scratch)?;
                            if !self.consume_byte(b':') {
                                return Err(ScanFailure::Syntax(format!(
                                    "JSON parse failed at byte {}: expected ':'",
                                    self.pos
                                )));
                            }
                            break;
                        }
                        if self.consume_byte(b'}') {
                            let _ = stack.pop();
                            continue;
                        }
                        return Err(ScanFailure::Syntax(format!(
                            "JSON parse failed at byte {}: expected ',' or '}}'",
                            self.pos
                        )));
                    }
                }
            }
        }
    }
}

fn parse_hex4(bytes: &[u8], offset: usize) -> Result<u16, ScanFailure> {
    let Some(slice) = bytes.get(offset..offset + 4) else {
        return Err(ScanFailure::Syntax(format!(
            "JSON parse failed at byte {offset}: an invalid escape in a string"
        )));
    };
    let mut val: u16 = 0;
    for &b in slice {
        let digit = match b {
            b'0'..=b'9' => u16::from(b - b'0'),
            b'a'..=b'f' => u16::from(b - b'a' + 10),
            b'A'..=b'F' => u16::from(b - b'A' + 10),
            _ => {
                return Err(ScanFailure::Syntax(format!(
                    "JSON parse failed at byte {offset}: an invalid escape in a string"
                )));
            }
        };
        val = (val << 4) | digit;
    }
    Ok(val)
}

/// Returns `Some(n)` iff `key` is an ECMAScript array-index string: `"0"` or
/// `[1-9][0-9]*` representing an integer `0..=4294967294` (`2^32 - 2`), which
/// `JSON.parse` reorders to the front of an object in ascending numeric order.
#[inline]
pub(crate) fn is_ecmascript_array_index(key: &str) -> Option<u32> {
    let bytes = key.as_bytes();
    if bytes.is_empty() || bytes.len() > 10 {
        return None;
    }
    if bytes.len() == 1 {
        return bytes[0].is_ascii_digit().then(|| u32::from(bytes[0] - b'0'));
    }
    if bytes[0] == b'0' || !bytes[0].is_ascii_digit() {
        return None;
    }
    let mut val: u64 = 0;
    for &b in bytes {
        if !b.is_ascii_digit() {
            return None;
        }
        val = val * 10 + u64::from(b - b'0');
    }
    // ECMAScript array index: 0 <= n < 2^32 - 1 (i.e. <= 4294967294).
    if val < u64::from(u32::MAX) {
        Some(val as u32)
    } else {
        None
    }
}
