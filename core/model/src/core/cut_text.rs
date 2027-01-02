//! The cut of a text to a byte bound.
//!
//! The reads and the wire both cut a text that the core states in full (a
//! quarantine detail, a check detail) to the bound that its answer allows. One
//! function states the cut, so a read through a direct attempt and a read over
//! the wire give the same text.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::refusal::text::TRUNCATION_MARK;

/// The text `text` cut to at most `max_bytes` bytes on a character boundary. A
/// cut text ends with the truncation mark. A text within the bound is returned
/// as it is. Pure.
pub fn cut_text_to_bytes(text: &str, max_bytes: usize) -> String {
    match text.len() <= max_bytes {
        true => text.to_owned(),
        false => {
            let room = max_bytes.saturating_sub(TRUNCATION_MARK.len());
            let mut cut = truncate_utf8_to_bytes(text, room);
            cut.push_str(TRUNCATION_MARK);
            cut
        }
    }
}

/// Truncates `text` on a valid UTF-8 character boundary so its byte length is
/// at most `max_bytes`.
pub fn truncate_utf8_to_bytes(text: &str, max_bytes: usize) -> String {
    if text.len() <= max_bytes {
        return text.to_owned();
    }
    let mut end = max_bytes;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    text[..end].to_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_truncation_ends_on_a_character_boundary() {
        assert_eq!(truncate_utf8_to_bytes("ééé", 3), "é");
        assert_eq!(truncate_utf8_to_bytes("ééé", 6), "ééé");
    }

    #[test]
    fn a_text_within_the_bound_is_not_cut() {
        assert_eq!(cut_text_to_bytes("abc", 3), "abc");
    }

    #[test]
    fn a_longer_text_is_cut_and_ends_with_the_truncation_mark() {
        let cut = cut_text_to_bytes(&"a".repeat(100), 40);
        assert_eq!(cut.len(), 40);
        assert!(cut.ends_with(TRUNCATION_MARK));
    }

    #[test]
    fn a_cut_never_splits_a_character() {
        let cut = cut_text_to_bytes(&"é".repeat(50), 41);
        assert!(cut.len() <= 41);
        assert!(cut.ends_with(TRUNCATION_MARK));
    }
}
