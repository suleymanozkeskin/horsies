//! The JSON text of one value, written into the output blocks. The text is
//! the text of `json.dumps(value, ensure_ascii=False,
//! separators=(',', ':'), allow_nan=False)`:
//!
//! - compact separators;
//! - characters as they are, and escapes only for `"`, `\` and U+0000 to
//!   U+001F (`\b \f \n \r \t`, else `\u00xx` in lower case); U+007F, U+2028
//!   and U+2029 stay raw;
//! - floats in the `repr` form of Python (`1e-05`, `1e+16`, `123.0`),
//!   written by the float formatter of the core.

use horsies_core::values::{format_stored_float, FloatNotFinite, STORED_FLOAT_TEXT_MAXIMUM};

use super::blocks::{OutputBlocks, OverBound};

/// A byte that JSON escapes in a string, and its escape.
fn escape_of(byte: u8) -> Option<[u8; 6]> {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let short = |letter: u8| Some([b'\\', letter, 0, 0, 0, 0]);
    match byte {
        b'"' => short(b'"'),
        b'\\' => short(b'\\'),
        0x08 => short(b'b'),
        0x0c => short(b'f'),
        b'\n' => short(b'n'),
        b'\r' => short(b'r'),
        b'\t' => short(b't'),
        0x00..=0x1f => Some([
            b'\\',
            b'u',
            b'0',
            b'0',
            HEX[usize::from(byte >> 4)],
            HEX[usize::from(byte & 0x0f)],
        ]),
        _ => None,
    }
}

/// The length of an escape from `escape_of`: two bytes for a short escape,
/// six for `\u00xx`.
fn escape_len(escape: &[u8; 6]) -> usize {
    match escape[1] {
        b'u' => 6,
        _ => 2,
    }
}

/// Write `text` as the body of a JSON string: escaped, with no quotes.
/// UTF-8 bytes of 0x80 and above are never escaped, so the text is escaped
/// byte by byte and stays valid UTF-8.
pub(super) fn push_escaped(out: &mut OutputBlocks, text: &str) -> Result<(), OverBound> {
    let bytes = text.as_bytes();
    let mut run_start = 0;
    for (position, &byte) in bytes.iter().enumerate() {
        let Some(escape) = escape_of(byte) else {
            continue;
        };
        out.push(&bytes[run_start..position])?;
        out.push(&escape[..escape_len(&escape)])?;
        run_start = position + 1;
    }
    out.push(&bytes[run_start..])
}

/// Write `value` in decimal.
pub(super) fn push_i64(out: &mut OutputBlocks, value: i64) -> Result<(), OverBound> {
    push_digits(out, value < 0, value.unsigned_abs())
}

/// Write `value` in decimal.
pub(super) fn push_u64(out: &mut OutputBlocks, value: u64) -> Result<(), OverBound> {
    push_digits(out, false, value)
}

fn push_digits(
    out: &mut OutputBlocks,
    negative: bool,
    mut magnitude: u64,
) -> Result<(), OverBound> {
    // 20 digits hold u64::MAX, and one byte more holds the sign.
    let mut buffer = [0u8; 21];
    let mut start = buffer.len();
    loop {
        start -= 1;
        buffer[start] = b'0' + u8::try_from(magnitude % 10).unwrap_or(0);
        magnitude /= 10;
        if magnitude == 0 {
            break;
        }
    }
    if negative {
        start -= 1;
        buffer[start] = b'-';
    }
    out.push(&buffer[start..])
}

/// What stopped a float write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum FloatStop {
    NotFinite(FloatNotFinite),
    OverBound(OverBound),
}

/// Write a finite float in the `repr` form of Python.
pub(super) fn push_float(out: &mut OutputBlocks, value: f64) -> Result<(), FloatStop> {
    let mut buffer = [0; STORED_FLOAT_TEXT_MAXIMUM];
    let text = format_stored_float(value, &mut buffer).map_err(FloatStop::NotFinite)?;
    out.push(text.as_bytes()).map_err(FloatStop::OverBound)
}

/// Write a JSON `true` or `false`.
pub(super) fn push_bool(out: &mut OutputBlocks, value: bool) -> Result<(), OverBound> {
    out.push(if value { b"true" } else { b"false" })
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
            (0.0001, "0.0001"),
            (1e16, "1e+16"),
            (1e15, "1000000000000000.0"),
            (5e-324, "5e-324"),
            (f64::MAX, "1.7976931348623157e+308"),
            (123.0, "123.0"),
            (-2.225_073_858_507_201_4e-308, "-2.2250738585072014e-308"),
            // In the middle of two shortest texts: Python takes the even digit.
            (2.0_f64.powi(-25), "2.9802322387695312e-08"),
            (2.0_f64.powi(-24), "5.960464477539063e-08"),
        ] {
            let mut out = OutputBlocks::new(usize::MAX);
            push_float(&mut out, value).expect("finite and under the bound");
            assert_eq!(
                String::from_utf8(out.into_bytes()).expect("ASCII"),
                expected
            );
        }
    }

    #[test]
    fn a_float_that_is_not_finite_is_refused() {
        for value in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let mut out = OutputBlocks::new(usize::MAX);
            assert_eq!(
                push_float(&mut out, value),
                Err(FloatStop::NotFinite(FloatNotFinite))
            );
            assert!(out.into_bytes().is_empty());
        }
    }

    #[test]
    fn f_v06_push_float_allocates_zero_heap_memory() {
        let mut out = OutputBlocks::new(usize::MAX);
        // Warm up the first OutputBlocks chunk past its 64-byte initial capacity so block growth is excluded.
        out.push(&[b' '; 65]).expect("warmup push");
        let (res, stats) =
            crate::efficiency_counts::measure_allocs(|| push_float(&mut out, 123.456_789));
        assert_eq!(res, Ok(()));
        assert_eq!(
            stats.allocs, 0,
            "F-V06: push_float made {} heap allocation(s) ({} bytes) for one float",
            stats.allocs, stats.bytes
        );
    }
}
