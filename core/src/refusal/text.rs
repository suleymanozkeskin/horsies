//! The texts of a refusal and of a defect, each with its byte bound.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::broker::terminalization::truncate_utf8_to_bytes;
use crate::core::defaults::ERROR_MESSAGE_MAXIMUM;

/// The most bytes of the detail of a refusal.
pub const REFUSAL_DETAIL_MAXIMUM_BYTES: usize = 1_024;

/// The text that ends a detail that was cut.
pub const TRUNCATION_MARK: &str = " [truncated]";

/// The most bytes of a text that a host gives (a panic message, an error
/// message): the bound of the message of a task end.
pub const HOST_TEXT_MAXIMUM_BYTES: usize = ERROR_MESSAGE_MAXIMUM;

/// The detail of a refusal: at most [`REFUSAL_DETAIL_MAXIMUM_BYTES`] bytes. A
/// longer text is cut on a character boundary and ends with
/// [`TRUNCATION_MARK`], so the whole text keeps within the bound. Frozen.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RefusalDetail {
    text: Box<str>,
}

impl RefusalDetail {
    /// The detail of `text`: `text` itself when it fits, else its cut form
    /// allocated in a single exact-sized buffer. Pure.
    pub fn new(text: &str) -> Self {
        if text.len() <= REFUSAL_DETAIL_MAXIMUM_BYTES {
            return Self {
                text: Box::<str>::from(text),
            };
        }
        let room = REFUSAL_DETAIL_MAXIMUM_BYTES - TRUNCATION_MARK.len();
        let mut end = room.min(text.len());
        while !text.is_char_boundary(end) {
            end -= 1;
        }
        let mut cut = String::with_capacity(end + TRUNCATION_MARK.len());
        cut.push_str(&text[..end]);
        cut.push_str(TRUNCATION_MARK);
        Self {
            text: cut.into_boxed_str(),
        }
    }

    /// The detail text.
    pub fn as_str(&self) -> &str {
        &self.text
    }
}

/// A text from a host or from a panic: at most [`HOST_TEXT_MAXIMUM_BYTES`]
/// bytes, cut on a character boundary. Frozen.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BoundedText(String);

impl BoundedText {
    /// The bounded form of `text`. Pure.
    pub fn new(text: &str) -> Self {
        Self(truncate_utf8_to_bytes(text, HOST_TEXT_MAXIMUM_BYTES))
    }

    /// The text.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[cfg(test)]
mod size_tests {
    use super::*;

    /// A detail stays compact (no larger than a `String`).
    #[test]
    fn a_detail_is_no_larger_than_a_string() {
        assert!(std::mem::size_of::<RefusalDetail>() <= std::mem::size_of::<String>());
    }

    #[test]
    fn refusal_detail_truncation_makes_one_alloc() {
        use crate::test_support::allocator::alloc_count_of_this_thread;

        let long = "é".repeat(REFUSAL_DETAIL_MAXIMUM_BYTES);
        let before = alloc_count_of_this_thread();
        let detail = RefusalDetail::new(&long);
        let allocs = alloc_count_of_this_thread() - before;

        assert!(detail.as_str().len() <= REFUSAL_DETAIL_MAXIMUM_BYTES);
        assert!(detail.as_str().ends_with(TRUNCATION_MARK));
        assert_eq!(
            allocs, 1,
            "RefusalDetail::new truncation must allocate 1 exact buffer (was 3), got {allocs}"
        );
    }
}
