//! Split points of one checked JSON text, for a caller that parses it in parts.
//!
//! The byte checker knows the open containers at each place of the text. At a split it records the place and these
//! containers. The caller closes them after one range and opens them again before the next, so each range is JSON text
//! of its own.
//!
//! The record is a flat list of `u32` words, one group for each split:
//!
//! - `0, at` (between two members: `at` is the comma), or `1, start, end` (around a string literal);
//! - the number of the open containers, then each one from the outermost: `0` an array, `1, key` an object at its
//!   member `key` (an index into the key table), `2` an object between two members.

use std::num::NonZeroUsize;

const SPLIT_AT_COMMA: u32 = 0;
const SPLIT_AROUND_STRING: u32 = 1;

const OPEN_ARRAY: u32 = 0;
const OPEN_OBJECT_AT_MEMBER: u32 = 1;
const OPEN_OBJECT_BETWEEN_MEMBERS: u32 = 2;

/// A string literal of at least this part of the longest range gets a split on each side.
const STRING_PART_OF_RANGE: usize = 4;
/// The next comma ends a range that has at least this part of the longest range.
const FILLED_PART_OF_RANGE: usize = 2;

/// How the caller of a resumable check parses the text after it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParseRanges {
    /// In one part: the check records no split.
    Whole,
    /// In ranges of at most this many bytes. A member name, a number or white space between two splits can make a range
    /// longer: only commas and long string values are split points.
    AtMost(NonZeroUsize),
}

/// One container that is open at a split.
pub(super) enum OpenContainer {
    Array,
    /// An object, and the member of it that holds the split.
    ObjectAtMember {
        key_id: u32,
    },
    ObjectBetweenMembers,
}

/// The splits of one check, in the order of the text.
pub(super) struct RangeSplits {
    range_maximum: usize,
    /// Where the range that is open now began.
    range_start: usize,
    words: Vec<u32>,
}

impl RangeSplits {
    pub(super) fn new(range_maximum: NonZeroUsize) -> Self {
        Self {
            range_maximum: range_maximum.get(),
            range_start: 0,
            words: Vec::new(),
        }
    }

    /// Whether the comma at `at` ends the open range.
    #[inline]
    pub(super) fn ends_at_comma(&self, at: usize) -> bool {
        at.saturating_sub(self.range_start) >= self.range_maximum / FILLED_PART_OF_RANGE
    }

    /// Whether the string literal of `len` bytes gets a range of its own.
    #[inline]
    pub(super) fn takes_out_string(&self, len: usize) -> bool {
        len >= self.range_maximum / STRING_PART_OF_RANGE
    }

    pub(super) fn begin_at_comma(&mut self, at: usize, open_count: usize) {
        self.words
            .extend([SPLIT_AT_COMMA, word(at), word(open_count)]);
        self.range_start = at + 1;
    }

    pub(super) fn begin_around_string(&mut self, start: usize, end: usize, open_count: usize) {
        self.words.extend([
            SPLIT_AROUND_STRING,
            word(start),
            word(end),
            word(open_count),
        ]);
        self.range_start = end;
    }

    pub(super) fn push_open(&mut self, container: &OpenContainer) {
        match container {
            OpenContainer::Array => self.words.push(OPEN_ARRAY),
            OpenContainer::ObjectAtMember { key_id } => {
                self.words.extend([OPEN_OBJECT_AT_MEMBER, *key_id]);
            }
            OpenContainer::ObjectBetweenMembers => self.words.push(OPEN_OBJECT_BETWEEN_MEMBERS),
        }
    }

    pub(super) fn finish(&mut self) -> Vec<u32> {
        std::mem::take(&mut self.words)
    }
}

/// A place in the text, or a count of its parts, as a word. The largest stored value is far below 4 GiB, so a number that
/// does not fit is a defect.
pub(super) fn word(number: usize) -> u32 {
    match u32::try_from(number) {
        Ok(word) => word,
        Err(err) => panic!("{number}, a place in a checked text, does not fit u32: {err}"),
    }
}
