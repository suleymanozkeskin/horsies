//! The texts of a refusal and of a defect, each with its byte bound.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::core::cut_text::truncate_utf8_to_bytes;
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
        Self::of_parts(&[text])
    }

    /// The detail of the text that `parts` make in their order, written into a
    /// single exact-sized buffer: the whole text when it fits, else its start,
    /// cut on a character boundary, and [`TRUNCATION_MARK`]. A part after the
    /// cut is not read. It makes no copy of a part that the cut leaves out, so
    /// a long part costs no more than the bound. Pure.
    pub fn of_parts(parts: &[&str]) -> Self {
        let whole: usize = parts.iter().map(|part| part.len()).sum();
        if whole <= REFUSAL_DETAIL_MAXIMUM_BYTES {
            let mut text = String::with_capacity(whole);
            parts.iter().for_each(|part| text.push_str(part));
            return Self {
                text: text.into_boxed_str(),
            };
        }
        let room = REFUSAL_DETAIL_MAXIMUM_BYTES - TRUNCATION_MARK.len();
        let (whole_parts, last) = start_within(parts, room);
        let kept: usize = whole_parts.iter().map(|part| part.len()).sum();
        let mut text = String::with_capacity(kept + last.len() + TRUNCATION_MARK.len());
        whole_parts.iter().for_each(|part| text.push_str(part));
        text.push_str(last);
        text.push_str(TRUNCATION_MARK);
        Self {
            text: text.into_boxed_str(),
        }
    }

    /// The detail text.
    pub fn as_str(&self) -> &str {
        &self.text
    }
}

/// The start of the text of `parts` that fits in `room` bytes: the parts that
/// fit whole, then the longest start of the next part that ends on a character
/// boundary. No part after that one is kept, even when it would fit in the
/// bytes that the boundary leaves. Pure.
fn start_within<'parts, 'text>(
    parts: &'parts [&'text str],
    room: usize,
) -> (&'parts [&'text str], &'text str) {
    let mut left = room;
    for (index, part) in parts.iter().enumerate() {
        match part.len() <= left {
            true => left -= part.len(),
            false => {
                let mut end = left;
                while !part.is_char_boundary(end) {
                    end -= 1;
                }
                return (&parts[..index], &part[..end]);
            }
        }
    }
    (parts, "")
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
        use crate::model_test_support::allocator::alloc_count_of_this_thread;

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

    /// A part of 100 times the bound is not copied whole: one exact buffer, and
    /// at most the bound on the heap at each moment.
    #[test]
    fn a_detail_of_a_long_part_makes_one_alloc_of_at_most_the_bound() {
        use crate::model_test_support::allocator::{
            alloc_count_of_this_thread, held_bytes_of_this_thread, peak_bytes_of_this_thread,
            start_peak_of_this_thread,
        };

        let long = "c".repeat(REFUSAL_DETAIL_MAXIMUM_BYTES * 100);
        let bound = isize::try_from(REFUSAL_DETAIL_MAXIMUM_BYTES).expect("the bound fits");
        let before = alloc_count_of_this_thread();
        let held_before = held_bytes_of_this_thread();
        start_peak_of_this_thread();
        let detail = RefusalDetail::of_parts(&["SQLSTATE XX000: ", &long]);
        let allocs = alloc_count_of_this_thread() - before;
        let peak_above = peak_bytes_of_this_thread() - held_before;

        assert_eq!(detail.as_str().len(), REFUSAL_DETAIL_MAXIMUM_BYTES);
        assert!(detail.as_str().starts_with("SQLSTATE XX000: cc"));
        assert_eq!(allocs, 1, "one exact buffer, got {allocs}");
        assert!(peak_above <= bound, "{peak_above} bytes above the start");
    }
}
