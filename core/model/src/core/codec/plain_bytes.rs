//! Where the plain bytes of a JSON string end: at a quote, a backslash or a
//! control character.
//!
//! The strict read asks it for each string that it reads, and the writer for
//! each text that it writes. Strings are most of the bytes of a JSON text, so
//! one step looks at 16 bytes: with the vector instructions that each x86_64
//! processor (SSE2) and each aarch64 processor (NEON) has, and with the
//! arithmetic of 64-bit words on another processor. The build makes the
//! choice, not the running program.
//!
//! The functions take a slice or an array of 16 bytes and never an address, so
//! the `unsafe` of a processor says that the build has its instructions, and
//! nothing about memory.

/// The bytes that one step looks at: one vector register of SSE2 and of NEON.
pub(super) const CHUNK_BYTES: usize = 16;

/// Whether `byte` ends the plain bytes of a JSON string. Pure.
#[inline]
const fn ends_plain_bytes(byte: u8) -> bool {
    byte == b'"' || byte == b'\\' || byte < b' '
}

/// The place of the first byte of `bytes` that ends the plain bytes of a JSON
/// string, or `None` when all are plain. Pure.
#[inline]
pub(super) fn end_of_plain_bytes(bytes: &[u8]) -> Option<usize> {
    let Some(last) = bytes.last_chunk::<CHUNK_BYTES>() else {
        return end_in_few_bytes(bytes);
    };
    let (chunks, rest) = bytes.as_chunks::<CHUNK_BYTES>();
    for (number, chunk) in chunks.iter().enumerate() {
        if let Some(place) = end_in_chunk(chunk) {
            return Some(number * CHUNK_BYTES + place);
        }
    }
    match rest.is_empty() {
        true => None,
        // The bytes before the rest are plain, so an end in the last chunk is
        // in the rest.
        false => end_in_chunk(last).map(|place| bytes.len() - CHUNK_BYTES + place),
    }
}

/// [`end_of_plain_bytes`] of fewer than 16 bytes. Two parts of one size cover
/// them, the first one and the last one. A byte in both has one answer. Pure.
#[inline]
fn end_in_few_bytes(bytes: &[u8]) -> Option<usize> {
    if let (Some(first), Some(last)) = (bytes.first_chunk::<8>(), bytes.last_chunk::<8>()) {
        let words = [u64::from_le_bytes(*first), u64::from_le_bytes(*last)];
        return end_in_words(words).map(|place| match place < 8 {
            true => place,
            false => place + bytes.len() - 16,
        });
    }
    if let (Some(first), Some(last)) = (bytes.first_chunk::<4>(), bytes.last_chunk::<4>()) {
        let halves = [u32::from_le_bytes(*first), u32::from_le_bytes(*last)].map(u64::from);
        return end_in_words([halves[0] | (halves[1] << 32), PLAIN_WORD]).map(|place| {
            match place < 4 {
                true => place,
                false => place + bytes.len() - 8,
            }
        });
    }
    bytes.iter().position(|byte| ends_plain_bytes(*byte))
}

/// Eight plain bytes.
const PLAIN_WORD: u64 = u64::from_le_bytes([b' '; 8]);

/// [`end_of_plain_bytes`] of one chunk, with the instructions of SSE2.
#[cfg(all(target_arch = "x86_64", target_feature = "sse2"))]
#[inline]
pub(super) fn end_in_chunk(chunk: &[u8; CHUNK_BYTES]) -> Option<usize> {
    use std::arch::x86_64::{
        _mm_cmpeq_epi8, _mm_max_epu8, _mm_movemask_epi8, _mm_or_si128, _mm_set1_epi8,
        _mm_set_epi64x,
    };

    /// One bit for each byte of `chunk`, set where the plain bytes end. The
    /// lowest bit is the first byte.
    #[inline]
    #[target_feature(enable = "sse2")]
    fn ends_of(chunk: &[u8; CHUNK_BYTES]) -> i32 {
        let [low, high] = words_of(chunk);
        let bytes = _mm_set_epi64x(high.cast_signed(), low.cast_signed());
        let quotes = _mm_cmpeq_epi8(bytes, _mm_set1_epi8(b'"'.cast_signed()));
        let backslashes = _mm_cmpeq_epi8(bytes, _mm_set1_epi8(b'\\'.cast_signed()));
        // SSE2 compares signed bytes only. The larger one of a byte and the
        // last control character is that character for a control character alone.
        let last_control = _mm_set1_epi8(0x1f);
        let controls = _mm_cmpeq_epi8(_mm_max_epu8(bytes, last_control), last_control);
        _mm_movemask_epi8(_mm_or_si128(_mm_or_si128(quotes, backslashes), controls))
    }

    // SAFETY: the one condition of `ends_of` is a processor with SSE2, and the
    // `cfg` of this function holds only for a build that needs one.
    let ends = unsafe { ends_of(chunk) };
    match ends {
        0 => None,
        ends => Some(ends.trailing_zeros() as usize),
    }
}

/// [`end_of_plain_bytes`] of one chunk, with the instructions of NEON.
#[cfg(all(
    target_arch = "aarch64",
    target_feature = "neon",
    target_endian = "little"
))]
#[inline]
pub(super) fn end_in_chunk(chunk: &[u8; CHUNK_BYTES]) -> Option<usize> {
    use std::arch::aarch64::{
        vceqq_u8, vcltq_u8, vcombine_u8, vcreate_u8, vdupq_n_u8, vget_lane_u64, vorrq_u8,
        vreinterpret_u64_u8, vreinterpretq_u16_u8, vshrn_n_u16,
    };

    /// Four bits for each byte of `chunk`, set where the plain bytes end. The
    /// lowest four bits are the first byte.
    #[inline]
    #[target_feature(enable = "neon")]
    fn ends_of(chunk: &[u8; CHUNK_BYTES]) -> u64 {
        let [low, high] = words_of(chunk);
        let bytes = vcombine_u8(vcreate_u8(low), vcreate_u8(high));
        let quotes = vceqq_u8(bytes, vdupq_n_u8(b'"'));
        let backslashes = vceqq_u8(bytes, vdupq_n_u8(b'\\'));
        let controls = vcltq_u8(bytes, vdupq_n_u8(b' '));
        let ends = vorrq_u8(vorrq_u8(quotes, backslashes), controls);
        // NEON has no instruction that takes one bit of each byte. A shift by
        // four that keeps the low half of each pair of bytes leaves four bits
        // of each byte.
        let halves = vshrn_n_u16::<4>(vreinterpretq_u16_u8(ends));
        vget_lane_u64::<0>(vreinterpret_u64_u8(halves))
    }

    // SAFETY: the one condition of `ends_of` is a processor with NEON, and the
    // `cfg` of this function holds only for a build that needs one.
    let ends = unsafe { ends_of(chunk) };
    match ends {
        0 => None,
        ends => Some((ends.trailing_zeros() / 4) as usize),
    }
}

/// [`end_of_plain_bytes`] of one chunk, on a processor whose vector
/// instructions this module does not know.
#[cfg(not(any(
    all(target_arch = "x86_64", target_feature = "sse2"),
    all(
        target_arch = "aarch64",
        target_feature = "neon",
        target_endian = "little"
    )
)))]
#[inline]
pub(super) fn end_in_chunk(chunk: &[u8; CHUNK_BYTES]) -> Option<usize> {
    end_in_words(words_of(chunk))
}

/// The two words of `chunk`. The lowest byte of a word is its first one. Pure.
#[inline]
const fn words_of(chunk: &[u8; CHUNK_BYTES]) -> [u64; 2] {
    let both = u128::from_le_bytes(*chunk);
    [both as u64, (both >> 64) as u64]
}

/// The place of the first byte of `words` that ends the plain bytes, with the
/// arithmetic of 64-bit words. Pure.
#[inline]
const fn end_in_words([low, high]: [u64; 2]) -> Option<usize> {
    match (ends_of_word(low), ends_of_word(high)) {
        (0, 0) => None,
        (0, ends) => Some(8 + (ends.trailing_zeros() / 8) as usize),
        (ends, _) => Some((ends.trailing_zeros() / 8) as usize),
    }
}

/// The high bit of each byte of `word` that ends the plain bytes. Pure.
///
/// A byte after a set one can have its bit set too: the subtraction borrows
/// from it. The first set bit is always right.
#[inline]
const fn ends_of_word(word: u64) -> u64 {
    const ONES: u64 = u64::MAX / 0xff;
    const HIGH_BITS: u64 = ONES << 7;
    const fn zero_bytes(word: u64) -> u64 {
        word.wrapping_sub(ONES) & !word & HIGH_BITS
    }
    // A control character has none of its three high bits.
    zero_bytes(word ^ (ONES * b'"' as u64))
        | zero_bytes(word ^ (ONES * b'\\' as u64))
        | zero_bytes(word & (ONES * 0xe0))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The answer for `bytes`, and the answer that the word form gives for
    /// their chunks. On x86_64 and aarch64 the first one uses the vector form.
    fn both_answers(bytes: &[u8]) -> [Option<usize>; 2] {
        let (chunks, rest) = bytes.as_chunks::<CHUNK_BYTES>();
        let by_words = chunks
            .iter()
            .enumerate()
            .find_map(|(number, chunk)| {
                end_in_words(words_of(chunk)).map(|place| number * CHUNK_BYTES + place)
            })
            .or_else(|| end_in_few_bytes(rest).map(|place| chunks.len() * CHUNK_BYTES + place));
        [end_of_plain_bytes(bytes), by_words]
    }

    #[test]
    fn each_byte_value_ends_the_plain_bytes_by_the_rule_at_each_place() {
        let mut bytes = [b'a'; 3 * CHUNK_BYTES + 1];
        for byte in 0..=u8::MAX {
            let ends = byte < 0x20 || byte == b'"' || byte == b'\\';
            for place in 0..bytes.len() {
                bytes[place] = byte;
                assert_eq!(
                    both_answers(&bytes),
                    [ends.then_some(place); 2],
                    "byte 0x{byte:02x} at {place}",
                );
                bytes[place] = b'a';
            }
        }
    }

    #[test]
    fn a_quote_at_each_place_of_a_text_of_each_length_is_found() {
        for length in 1..=3 * CHUNK_BYTES + 1 {
            let mut bytes = vec![b'a'; length];
            for place in 0..length {
                bytes[place] = b'"';
                assert_eq!(
                    both_answers(&bytes),
                    [Some(place); 2],
                    "{place} of {length}",
                );
                bytes[place] = b'a';
            }
        }
    }

    /// The borrow of the word form reaches the bytes after an end, so the
    /// first of two ends is the answer whatever stands beside it.
    #[test]
    fn the_first_of_two_ends_is_the_answer() {
        const NEAR_THE_LIMITS: [u8; 12] = [
            0x00, 0x01, 0x1f, 0x20, 0x21, b'"', 0x23, 0x5b, b'\\', 0x5d, 0x80, 0xff,
        ];
        for length in (2..=CHUNK_BYTES + 1).chain([3 * CHUNK_BYTES]) {
            for (first, next) in [0x00, 0x1f, b'"', b'\\']
                .into_iter()
                .flat_map(|first| NEAR_THE_LIMITS.map(|next| (first, next)))
            {
                for place in 0..length - 1 {
                    let mut bytes = vec![b'z'; length];
                    bytes[place] = first;
                    bytes[place + 1] = next;
                    assert_eq!(
                        both_answers(&bytes),
                        [Some(place); 2],
                        "0x{first:02x} and 0x{next:02x} at {place} of {length}",
                    );
                }
            }
        }
    }

    #[test]
    fn plain_bytes_of_each_length_have_no_end() {
        for length in 0..=4 * CHUNK_BYTES {
            for plain in [b' ', b'a', 0x7f, 0x80, 0xff] {
                assert_eq!(both_answers(&vec![plain; length]), [None; 2], "{length}");
            }
        }
    }
}
