//! Fast zero-allocation JSON text formatters and RFC 4648 base64 codec.
//!
//! Every writer writes straight into `OutputBlocks` using fixed stack buffers
//! (0 heap allocations per scalar):
//! - compact separators;
//! - escapes only `"`, `\` and U+0000..=U+001F (`\b \f \n \r \t`, else `\u00xx`
//!   lowercase); U+007F, U+2028 and U+2029 stay raw;
//! - floats in Python's exact `repr` form (`1e-05`, `1e+16`, `123.0`, `-0.0`)
//!   formatted on the stack via `zmij` (exact Python midpoint tie-breaking);
//! - integers via `itoa` (2-digit lookup table);
//! - RFC 4648 standard base64 encode/decode matching Python
//!   `base64.b64encode` / `base64.b64decode(..., validate=True)`.

use pyo3::prelude::*;
use pyo3::types::PyBytes;

use super::blocks::{OutputBlocks, OverBound};

/// The decimal exponents that Python writes in fixed notation (`Python/pystrtod.c`).
const PYTHON_FIXED_EXPONENTS: std::ops::RangeInclusive<i32> = -4..=15;

/// Fixed lookup table: non-zero if a byte must be escaped in a JSON string.
const NEEDS_ESCAPE: [u8; 256] = {
    let mut table = [0u8; 256];
    let mut i = 0usize;
    while i < 0x20 {
        table[i] = 1;
        i += 1;
    }
    table[b'"' as usize] = 1;
    table[b'\\' as usize] = 1;
    table
};

/// Write `text` as the body of a JSON string: escaped, with no surrounding quotes.
/// UTF-8 bytes >= 0x80 are never escaped, so scanning raw bytes preserves UTF-8.
#[inline]
pub(super) fn push_escaped(out: &mut OutputBlocks, text: &str) -> Result<(), OverBound> {
    let bytes = text.as_bytes();
    let mut run_start = 0usize;
    let mut i = 0usize;
    let len = bytes.len();
    while i < len {
        // Unrolled scan for the common ASCII/UTF-8 unescaped run.
        let b = bytes[i];
        if NEEDS_ESCAPE[usize::from(b)] == 0 {
            i += 1;
            continue;
        }
        if i > run_start {
            out.push(&bytes[run_start..i])?;
        }
        push_escape_byte(out, b)?;
        i += 1;
        run_start = i;
    }
    if run_start < len {
        out.push(&bytes[run_start..])?;
    }
    Ok(())
}

/// Write a quoted JSON string (`"..."`).
#[inline]
pub(super) fn push_json_str(out: &mut OutputBlocks, text: &str) -> Result<(), OverBound> {
    out.push_byte(b'"')?;
    push_escaped(out, text)?;
    out.push_byte(b'"')
}

/// Escape `text` into a newly allocated boxed byte slice with surrounding
/// prefix and suffix (used once at plan compile time for pre-escaped object keys).
pub(super) fn preescape_key_prefix(first: bool, key: &str) -> Box<[u8]> {
    let mut blocks = OutputBlocks::new(usize::MAX);
    if !first {
        let _ = blocks.push_byte(b',');
    }
    let _ = push_json_str(&mut blocks, key);
    let _ = blocks.push_byte(b':');
    blocks.into_bytes().into_boxed_slice()
}

#[cold]
#[inline(never)]
fn push_escape_byte(out: &mut OutputBlocks, byte: u8) -> Result<(), OverBound> {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    match byte {
        b'"' => out.push(b"\\\""),
        b'\\' => out.push(b"\\\\"),
        0x08 => out.push(b"\\b"),
        0x0c => out.push(b"\\f"),
        b'\n' => out.push(b"\\n"),
        b'\r' => out.push(b"\\r"),
        b'\t' => out.push(b"\\t"),
        _ => {
            let esc = [
                b'\\',
                b'u',
                b'0',
                b'0',
                HEX[usize::from(byte >> 4)],
                HEX[usize::from(byte & 0x0f)],
            ];
            out.push(&esc)
        }
    }
}

/// Write `value` in decimal using `itoa` (0 heap allocations).
#[inline]
pub(super) fn push_i64(out: &mut OutputBlocks, value: i64) -> Result<(), OverBound> {
    let mut buf = itoa::Buffer::new();
    out.push(buf.format(value).as_bytes())
}

/// Write `value` in decimal using `itoa` (0 heap allocations).
#[inline]
pub(super) fn push_u64(out: &mut OutputBlocks, value: u64) -> Result<(), OverBound> {
    let mut buf = itoa::Buffer::new();
    out.push(buf.format(value).as_bytes())
}

/// A float that JSON cannot write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct NotFinite;

/// What stopped a float write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum FloatStop {
    NotFinite(NotFinite),
    OverBound(OverBound),
}

/// Write a finite float in the exact `repr` form of Python with zero heap
/// allocations, using `zmij` for shortest-roundtrip decimal digits matching
/// Python's midpoint tie-breaking.
#[inline]
pub(super) fn push_float(out: &mut OutputBlocks, value: f64) -> Result<(), FloatStop> {
    if !value.is_finite() {
        return Err(FloatStop::NotFinite(NotFinite));
    }
    if value == 0.0 {
        let bytes: &[u8] = if value.is_sign_negative() {
            b"-0.0"
        } else {
            b"0.0"
        };
        return out.push(bytes).map_err(FloatStop::OverBound);
    }
    let mut zmij_buf = zmij::Buffer::new();
    let raw = zmij_buf.format_finite(value).as_bytes();
    if (1e-4..1e16).contains(&value.abs()) && !raw.contains(&b'e') {
        return out.push(raw).map_err(FloatStop::OverBound);
    }
    let mut stack = [0u8; 40];
    let len = format_python_float_from_zmij(raw, &mut stack);
    out.push(&stack[..len]).map_err(FloatStop::OverBound)
}

/// Reformat `zmij::Buffer::format_finite(value)` (non-zero finite f64) into
/// Python's exact `repr(float)` notation inside `dst` (at most 32 bytes).
///
/// `zmij` emits either:
/// - decimal with `.` (e.g. `123.0`, `0.0001`, `123456789012345.0`, `-0.00001`)
/// - scientific with `e` (e.g. `1e16`, `1.23e-5`, `5e-324`, `1.7976931348623157e308`)
///
/// We parse the significant digits and decimal exponent directly from `raw`
/// onto the stack, then format using Python's exact exponent rule (`-4..=15`
/// fixed, else scientific with explicit `e+XX`/`e-XX` and at least 2 exponent
/// digits). Zero heap allocations.
fn format_python_float_from_zmij(raw: &[u8], dst: &mut [u8; 40]) -> usize {
    let mut pos = 0usize;
    let negative = raw.first() == Some(&b'-');
    if negative {
        pos = 1;
    }

    // Extract significant digits (stripping leading zeros and trailing zeros)
    // and compute the base-10 exponent `exp` where value = d[0].d[1..] * 10^exp.
    let mut digits = [0u8; 24];
    let mut dlen = 0usize;
    let mut seen_dot = false;
    let mut seen_nonzero = false;
    let mut exp: i32 = -1;
    let mut raw_exp: i32 = 0;

    while pos < raw.len() {
        let b = raw[pos];
        pos += 1;
        match b {
            b'0'..=b'9' => {
                if !seen_nonzero {
                    if b == b'0' {
                        if seen_dot {
                            exp -= 1;
                        }
                        continue;
                    }
                    seen_nonzero = true;
                    if !seen_dot {
                        exp = 0;
                    }
                } else if !seen_dot {
                    exp += 1;
                }
                digits[dlen] = b;
                dlen += 1;
            }
            b'.' => {
                seen_dot = true;
            }
            b'e' | b'E' => {
                let mut exp_neg = false;
                if pos < raw.len() {
                    if raw[pos] == b'-' {
                        exp_neg = true;
                        pos += 1;
                    } else if raw[pos] == b'+' {
                        pos += 1;
                    }
                }
                let mut mag: i32 = 0;
                while pos < raw.len() {
                    mag = mag * 10 + i32::from(raw[pos] - b'0');
                    pos += 1;
                }
                raw_exp = if exp_neg { -mag } else { mag };
                break;
            }
            _ => {}
        }
    }

    // Strip trailing zeros from significant digits.
    while dlen > 1 && digits[dlen - 1] == b'0' {
        dlen -= 1;
    }
    exp += raw_exp;

    let mut out = 0usize;
    if negative {
        dst[out] = b'-';
        out += 1;
    }

    if PYTHON_FIXED_EXPONENTS.contains(&exp) {
        if exp >= 0 {
            let integer_digits = usize::try_from(exp).unwrap_or(0) + 1;
            if dlen <= integer_digits {
                dst[out..out + dlen].copy_from_slice(&digits[..dlen]);
                out += dlen;
                let zeros = integer_digits - dlen;
                for z in &mut dst[out..out + zeros] {
                    *z = b'0';
                }
                out += zeros;
                dst[out] = b'.';
                dst[out + 1] = b'0';
                out += 2;
            } else {
                dst[out..out + integer_digits].copy_from_slice(&digits[..integer_digits]);
                out += integer_digits;
                dst[out] = b'.';
                out += 1;
                let frac = dlen - integer_digits;
                dst[out..out + frac].copy_from_slice(&digits[integer_digits..dlen]);
                out += frac;
            }
        } else {
            let leading_zeros = usize::try_from(exp.unsigned_abs() - 1).unwrap_or(0);
            dst[out] = b'0';
            dst[out + 1] = b'.';
            out += 2;
            for z in &mut dst[out..out + leading_zeros] {
                *z = b'0';
            }
            out += leading_zeros;
            dst[out..out + dlen].copy_from_slice(&digits[..dlen]);
            out += dlen;
        }
    } else {
        dst[out] = digits[0];
        out += 1;
        if dlen > 1 {
            dst[out] = b'.';
            out += 1;
            let rest = dlen - 1;
            dst[out..out + rest].copy_from_slice(&digits[1..dlen]);
            out += rest;
        }
        dst[out] = b'e';
        dst[out + 1] = if exp < 0 { b'-' } else { b'+' };
        out += 2;
        let mag = exp.unsigned_abs();
        if mag < 100 {
            dst[out] = b'0' + u8::try_from(mag / 10).unwrap_or(0);
            dst[out + 1] = b'0' + u8::try_from(mag % 10).unwrap_or(0);
            out += 2;
        } else {
            dst[out] = b'0' + u8::try_from(mag / 100).unwrap_or(0);
            dst[out + 1] = b'0' + u8::try_from((mag / 10) % 10).unwrap_or(0);
            dst[out + 2] = b'0' + u8::try_from(mag % 10).unwrap_or(0);
            out += 3;
        }
    }
    out
}

/// Write a JSON `true` or `false`.
#[inline]
pub(super) fn push_bool(out: &mut OutputBlocks, value: bool) -> Result<(), OverBound> {
    out.push(if value { b"true" } else { b"false" })
}

// --- Stack RFC 4648 standard Base64 encode/decode ---

const B64_ENC: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

/// Reverse lookup table for RFC 4648 standard base64; `0xFF` marks invalid bytes.
const B64_DEC: [u8; 256] = {
    let mut table = [0xFFu8; 256];
    let mut i = 0usize;
    while i < 64 {
        table[B64_ENC[i] as usize] = i as u8;
        i += 1;
    }
    table
};

/// Encode `input` as a quoted JSON base64 string directly into `out` in stack
/// chunks (0 heap allocations, bounded immediately by `out.bound()`).
pub(super) fn push_base64_json_str(out: &mut OutputBlocks, input: &[u8]) -> Result<(), OverBound> {
    let encoded_len = input.len().div_ceil(3).saturating_mul(4);
    if encoded_len.saturating_add(2) > out.remaining() {
        return Err(OverBound);
    }
    out.push_byte(b'"')?;
    // 3072 raw bytes -> 4096 base64 bytes per stack chunk.
    let mut chunk_buf = [0u8; 4096];
    for chunk in input.chunks(3072) {
        let mut o = 0usize;
        let mut iter = chunk.chunks_exact(3);
        for triple in &mut iter {
            let n =
                (u32::from(triple[0]) << 16) | (u32::from(triple[1]) << 8) | u32::from(triple[2]);
            chunk_buf[o] = B64_ENC[((n >> 18) & 0x3F) as usize];
            chunk_buf[o + 1] = B64_ENC[((n >> 12) & 0x3F) as usize];
            chunk_buf[o + 2] = B64_ENC[((n >> 6) & 0x3F) as usize];
            chunk_buf[o + 3] = B64_ENC[(n & 0x3F) as usize];
            o += 4;
        }
        let rem = iter.remainder();
        match rem.len() {
            1 => {
                let n = u32::from(rem[0]) << 16;
                chunk_buf[o] = B64_ENC[((n >> 18) & 0x3F) as usize];
                chunk_buf[o + 1] = B64_ENC[((n >> 12) & 0x3F) as usize];
                chunk_buf[o + 2] = b'=';
                chunk_buf[o + 3] = b'=';
                o += 4;
            }
            2 => {
                let n = (u32::from(rem[0]) << 16) | (u32::from(rem[1]) << 8);
                chunk_buf[o] = B64_ENC[((n >> 18) & 0x3F) as usize];
                chunk_buf[o + 1] = B64_ENC[((n >> 12) & 0x3F) as usize];
                chunk_buf[o + 2] = B64_ENC[((n >> 6) & 0x3F) as usize];
                chunk_buf[o + 3] = b'=';
                o += 4;
            }
            _ => {}
        }
        out.push(&chunk_buf[..o])?;
    }
    out.push_byte(b'"')
}

/// Error returned when decoding base64 text; holds no part of the input text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Base64DecodeError {
    NonAscii,
    InvalidSyntax(&'static str),
}

impl Base64DecodeError {
    pub(super) fn message(self) -> &'static str {
        match self {
            Self::NonAscii => "invalid base64 bytes: a character that is not ASCII",
            Self::InvalidSyntax(detail) => detail,
        }
    }
}

/// Validate RFC 4648 base64 matching Python `base64.b64decode(s.encode('ascii'), validate=True)`
/// and compute exact decoded byte length.
fn validate_base64(text: &str) -> Result<(usize, usize), Base64DecodeError> {
    let bytes = text.as_bytes();
    if !bytes.is_ascii() {
        return Err(Base64DecodeError::NonAscii);
    }
    let len = bytes.len();
    if len == 0 {
        return Ok((0, 0));
    }
    if len % 4 != 0 {
        return Err(Base64DecodeError::InvalidSyntax(
            "invalid base64 bytes: Incorrect padding",
        ));
    }
    let pad = if bytes[len - 1] == b'=' {
        if bytes[len - 2] == b'=' {
            2
        } else {
            1
        }
    } else {
        0
    };
    let data_len = len - pad;
    // Validate every non-pad byte is in the base64 alphabet (no '=' inside body).
    for &b in &bytes[..data_len] {
        if B64_DEC[usize::from(b)] == 0xFF {
            return Err(Base64DecodeError::InvalidSyntax(
                "invalid base64 bytes: Only base64 data is allowed",
            ));
        }
    }
    let out_len = (len / 4) * 3 - pad;
    Ok((out_len, pad))
}

/// Decode base64 `text` directly into a newly allocated Python `bytes` object
/// (1 allocation, 0 intermediate `Vec<u8>`).
pub(super) fn decode_base64_to_pybytes<'py>(
    py: Python<'py>,
    text: &str,
) -> Result<PyResult<Bound<'py, PyBytes>>, Base64DecodeError> {
    let (out_len, pad) = validate_base64(text)?;
    let bytes = text.as_bytes();
    let res = PyBytes::new_with(py, out_len, |dst| {
        if out_len == 0 {
            return Ok(());
        }
        let full_quads = (bytes.len() / 4) - usize::from(pad > 0);
        let mut o = 0usize;
        for q in 0..full_quads {
            let base = q * 4;
            let a = u32::from(B64_DEC[usize::from(bytes[base])]);
            let b = u32::from(B64_DEC[usize::from(bytes[base + 1])]);
            let c = u32::from(B64_DEC[usize::from(bytes[base + 2])]);
            let d = u32::from(B64_DEC[usize::from(bytes[base + 3])]);
            let n = (a << 18) | (b << 12) | (c << 6) | d;
            dst[o] = ((n >> 16) & 0xFF) as u8;
            dst[o + 1] = ((n >> 8) & 0xFF) as u8;
            dst[o + 2] = (n & 0xFF) as u8;
            o += 3;
        }
        if pad > 0 {
            let base = full_quads * 4;
            let a = u32::from(B64_DEC[usize::from(bytes[base])]);
            let b = u32::from(B64_DEC[usize::from(bytes[base + 1])]);
            if pad == 2 {
                dst[o] = ((a << 2) | (b >> 4)) as u8;
            } else {
                let c = u32::from(B64_DEC[usize::from(bytes[base + 2])]);
                dst[o] = ((a << 2) | (b >> 4)) as u8;
                dst[o + 1] = (((b & 0x0F) << 4) | (c >> 2)) as u8;
            }
        }
        Ok(())
    });
    Ok(res)
}

// --- Stack UUID / ISO-8601 formatters ---

/// Write a `uuid::Uuid` as a quoted canonical lowercase hyphenated JSON string
/// (`"xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx"`) with zero heap allocations.
#[inline]
pub(super) fn push_uuid_json_str(out: &mut OutputBlocks, id: uuid::Uuid) -> Result<(), OverBound> {
    let mut buf = [0u8; 38];
    buf[0] = b'"';
    let _ = id.hyphenated().encode_lower(&mut buf[1..37]);
    buf[37] = b'"';
    out.push(&buf)
}

/// Write a UTC `chrono::DateTime<chrono::Utc>` as Python `in_utc.isoformat()`
/// quoted JSON string (`"YYYY-MM-DDTHH:MM:SS+00:00"` or
/// `"YYYY-MM-DDTHH:MM:SS.ffffff+00:00"`) with zero heap allocations.
pub(super) fn push_utc_datetime_json_str(
    out: &mut OutputBlocks,
    year: i32,
    month: u32,
    day: u32,
    hour: u32,
    minute: u32,
    second: u32,
    microsecond: u32,
) -> Result<(), OverBound> {
    let mut buf = [0u8; 36];
    buf[0] = b'"';
    write_4digits(&mut buf[1..5], year as u32);
    buf[5] = b'-';
    write_2digits(&mut buf[6..8], month);
    buf[8] = b'-';
    write_2digits(&mut buf[9..11], day);
    buf[11] = b'T';
    write_2digits(&mut buf[12..14], hour);
    buf[14] = b':';
    write_2digits(&mut buf[15..17], minute);
    buf[17] = b':';
    write_2digits(&mut buf[18..20], second);
    let mut pos = 20usize;
    if microsecond != 0 {
        buf[pos] = b'.';
        write_6digits(&mut buf[pos + 1..pos + 7], microsecond);
        pos += 7;
    }
    buf[pos..pos + 7].copy_from_slice(b"+00:00\"");
    pos += 7;
    out.push(&buf[..pos])
}

/// Write a calendar date as Python `date.isoformat()` quoted JSON string (`"YYYY-MM-DD"`).
pub(super) fn push_date_json_str(
    out: &mut OutputBlocks,
    year: i32,
    month: u32,
    day: u32,
) -> Result<(), OverBound> {
    let mut buf = [0u8; 12];
    buf[0] = b'"';
    write_4digits(&mut buf[1..5], year as u32);
    buf[5] = b'-';
    write_2digits(&mut buf[6..8], month);
    buf[8] = b'-';
    write_2digits(&mut buf[9..11], day);
    buf[11] = b'"';
    out.push(&buf)
}

#[inline]
fn write_2digits(dst: &mut [u8], v: u32) {
    dst[0] = b'0' + (v / 10) as u8;
    dst[1] = b'0' + (v % 10) as u8;
}

#[inline]
fn write_4digits(dst: &mut [u8], v: u32) {
    dst[0] = b'0' + ((v / 1000) % 10) as u8;
    dst[1] = b'0' + ((v / 100) % 10) as u8;
    dst[2] = b'0' + ((v / 10) % 10) as u8;
    dst[3] = b'0' + (v % 10) as u8;
}

#[inline]
fn write_6digits(dst: &mut [u8], v: u32) {
    dst[0] = b'0' + ((v / 100_000) % 10) as u8;
    dst[1] = b'0' + ((v / 10_000) % 10) as u8;
    dst[2] = b'0' + ((v / 1_000) % 10) as u8;
    dst[3] = b'0' + ((v / 100) % 10) as u8;
    dst[4] = b'0' + ((v / 10) % 10) as u8;
    dst[5] = b'0' + (v % 10) as u8;
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text_of(write: impl FnOnce(&mut OutputBlocks) -> Result<(), OverBound>) -> String {
        let mut out = OutputBlocks::new(usize::MAX);
        write(&mut out).expect("under the bound");
        String::from_utf8(out.into_bytes()).expect("valid UTF-8")
    }

    #[test]
    fn escapes_follow_json_dumps() {
        let written = text_of(|out| {
            push_escaped(
                out,
                "a\"b\\c\u{8}\u{c}\n\r\t\u{0}\u{1f}\u{7f}\u{2028}\u{2029}é€😀",
            )
        });

        assert_eq!(
            written,
            "a\\\"b\\\\c\\b\\f\\n\\r\\t\\u0000\\u001f\u{7f}\u{2028}\u{2029}é€😀"
        );
    }

    #[test]
    fn integers_at_the_edges_of_i64_and_u64() {
        assert_eq!(text_of(|out| push_i64(out, 0)), "0");
        assert_eq!(text_of(|out| push_i64(out, -1)), "-1");
        assert_eq!(
            text_of(|out| push_i64(out, i64::MIN)),
            "-9223372036854775808"
        );
        assert_eq!(
            text_of(|out| push_i64(out, i64::MAX)),
            "9223372036854775807"
        );
        assert_eq!(
            text_of(|out| push_u64(out, u64::MAX)),
            "18446744073709551615"
        );
    }

    #[test]
    fn floats_are_written_as_python_repr_writes_them() {
        for (value, expected) in [
            (0.0, "0.0"),
            (-0.0, "-0.0"),
            (1e-5, "1e-05"),
            (-1e-5, "-1e-05"),
            (0.0001, "0.0001"),
            (0.000123, "0.000123"),
            (1e16, "1e+16"),
            (-1e16, "-1e+16"),
            (1e15, "1000000000000000.0"),
            (5e-324, "5e-324"),
            (f64::MAX, "1.7976931348623157e+308"),
            (f64::MIN_POSITIVE, "2.2250738585072014e-308"),
            (123.0, "123.0"),
            (-123.0, "-123.0"),
            (0.1, "0.1"),
            (0.3, "0.3"),
            (1.5, "1.5"),
            (1e-4, "0.0001"),
            (9.999999999999999e15, "9999999999999999.0"),
            (1.23e100, "1.23e+100"),
            (1.23e-100, "1.23e-100"),
        ] {
            let mut out = OutputBlocks::new(usize::MAX);
            push_float(&mut out, value).expect("finite and under the bound");
            assert_eq!(
                String::from_utf8(out.into_bytes()).expect("ASCII"),
                expected,
                "mismatch for {value:?}"
            );
        }
    }

    #[test]
    fn a_float_that_is_not_finite_is_refused() {
        for value in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let mut out = OutputBlocks::new(usize::MAX);
            assert_eq!(
                push_float(&mut out, value),
                Err(FloatStop::NotFinite(NotFinite))
            );
            assert!(out.into_bytes().is_empty());
        }
    }

    #[test]
    fn base64_encode_matches_rfc4648() {
        for (raw, expected) in [
            (b"".as_slice(), "\"\""),
            (b"f", "\"Zg==\""),
            (b"fo", "\"Zm8=\""),
            (b"foo", "\"Zm9v\""),
            (b"foob", "\"Zm9vYg==\""),
            (b"fooba", "\"Zm9vYmE=\""),
            (b"foobar", "\"Zm9vYmFy\""),
        ] {
            assert_eq!(text_of(|out| push_base64_json_str(out, raw)), expected);
        }
    }

    #[test]
    fn base64_validate_matches_python() {
        assert_eq!(validate_base64(""), Ok((0, 0)));
        assert_eq!(validate_base64("AA=="), Ok((1, 2)));
        assert_eq!(validate_base64("AB=="), Ok((1, 2)));
        assert_eq!(validate_base64("Zm9v"), Ok((3, 0)));
        assert_eq!(validate_base64("üAAA"), Err(Base64DecodeError::NonAscii));
        assert!(matches!(
            validate_base64("AAA"),
            Err(Base64DecodeError::InvalidSyntax(_))
        ));
        assert!(matches!(
            validate_base64("A=AA"),
            Err(Base64DecodeError::InvalidSyntax(_))
        ));
        assert!(matches!(
            validate_base64("AA!A"),
            Err(Base64DecodeError::InvalidSyntax(_))
        ));
    }
}
