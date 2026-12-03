//! The cut of the texts of an exception record that the library writes.
//!
//! Every client stores the texts of an exception (`type`, `module`, `message`,
//! `repr`, `traceback`) cut to the bounds of this module, so the largest error
//! envelope that the library writes has a known size ([`MIN_STORED_SIZE`]).
//! The bounds and the mark are public so that the Python and TypeScript
//! clients render them from this source and cut by the same rule.
//!
//! The rule of a cut, in every client:
//! - A text of at most the bound is kept whole.
//! - A longer text is cut at a character boundary. The kept text and
//!   [`EXCEPTION_CUT_MARK`] together are at most the bound in UTF-8 bytes.
//! - A client that keeps the head of the text writes the mark after it. A
//!   client that keeps the tail writes the mark before it.
//!
//! [`MIN_STORED_SIZE`]: crate::core::task::MIN_STORED_SIZE

/// The longest `type`, `module`, `message` and `repr` of a stored exception
/// record, in bytes of UTF-8, the mark of a cut included.
pub const MAX_EXCEPTION_TEXT_BYTES: usize = 16 * 1024;

/// The longest `traceback` of a stored exception record, in bytes of UTF-8,
/// the mark of a cut included.
pub const MAX_TRACEBACK_BYTES: usize = 64 * 1024;

/// The text that marks a cut: after the kept head of a text, or before its
/// kept tail. Its bytes count inside the bound of the cut.
pub const EXCEPTION_CUT_MARK: &str = "[cut]";

const _MARK_FITS_EVERY_BOUND: () = assert!(
    EXCEPTION_CUT_MARK.len() < MAX_EXCEPTION_TEXT_BYTES
        && EXCEPTION_CUT_MARK.len() < MAX_TRACEBACK_BYTES
);

/// `text` cut to at most `limit` bytes of UTF-8, keeping its head.
///
/// - A text of at most `limit` bytes is returned as it is.
/// - A longer text is cut at a character boundary and ends with
///   [`EXCEPTION_CUT_MARK`]; the result is at most `limit` bytes.
///
/// `limit` is one of the bounds of this module. Pure. Does not log.
pub fn cut_exception_text_head(mut text: String, limit: usize) -> String {
    if text.len() <= limit {
        return text;
    }
    let mut end = limit.saturating_sub(EXCEPTION_CUT_MARK.len());
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    text.truncate(end);
    text.push_str(EXCEPTION_CUT_MARK);
    text
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_bounds_are_16_kib_and_64_kib() {
        assert_eq!(MAX_EXCEPTION_TEXT_BYTES, 16 * 1024);
        assert_eq!(MAX_TRACEBACK_BYTES, 64 * 1024);
        assert_eq!(EXCEPTION_CUT_MARK, "[cut]");
    }

    #[test]
    fn a_text_at_the_bound_is_kept_whole() {
        let text = "x".repeat(MAX_EXCEPTION_TEXT_BYTES);
        assert_eq!(
            cut_exception_text_head(text.clone(), MAX_EXCEPTION_TEXT_BYTES),
            text
        );
    }

    #[test]
    fn a_text_one_byte_over_the_bound_is_cut_with_the_mark_inside_the_bound() {
        let text = "x".repeat(MAX_EXCEPTION_TEXT_BYTES + 1);
        let kept = cut_exception_text_head(text, MAX_EXCEPTION_TEXT_BYTES);
        assert_eq!(kept.len(), MAX_EXCEPTION_TEXT_BYTES);
        assert!(kept.ends_with(EXCEPTION_CUT_MARK));
        assert!(kept.starts_with("xxxx"));
    }

    #[test]
    fn a_four_byte_character_across_the_cut_is_not_split() {
        let text = "😀".repeat(MAX_TRACEBACK_BYTES);
        let kept = cut_exception_text_head(text, MAX_TRACEBACK_BYTES);
        assert!(kept.len() <= MAX_TRACEBACK_BYTES);
        let body = kept
            .strip_suffix(EXCEPTION_CUT_MARK)
            .expect("a cut text ends with the mark");
        assert!(body.chars().all(|character| character == '😀'));
    }
}
