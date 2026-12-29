//! A text and a whole number that are always inside their bound: each is built
//! only through its checked constructor. And the bound of the body of a frame.

use serde::{Serialize, Serializer};

/// PostgreSQL cannot store a field of 1 GiB or more, so a larger input or
/// result could never be saved. This bound changes no outcome: it only fails
/// earlier.
pub const MAX_BODY_BYTES: u64 = (1 << 30) - 1;

/// Text of at most `MAX_CHARS` characters (Unicode scalar values, as
/// Python's `len`).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct BoundedText<const MAX_CHARS: usize>(String);

/// A text is longer than its bound.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the text has {chars} characters; the bound is {bound}")]
pub struct TextOverBound {
    pub chars: usize,
    pub bound: usize,
}

impl<const MAX_CHARS: usize> BoundedText<MAX_CHARS> {
    /// Keep `text` when it has at most `MAX_CHARS` characters.
    pub fn new(text: String) -> Result<Self, TextOverBound> {
        let chars = text.chars().count();
        match chars <= MAX_CHARS {
            true => Ok(Self(text)),
            false => Err(TextOverBound {
                chars,
                bound: MAX_CHARS,
            }),
        }
    }

    /// The first `MAX_CHARS` characters of `text`.
    pub fn cut(text: &str) -> Self {
        Self(text.chars().take(MAX_CHARS).collect())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn into_string(self) -> String {
        self.0
    }
}

impl<const MAX_CHARS: usize> std::fmt::Display for BoundedText<MAX_CHARS> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl<const MAX_CHARS: usize> Serialize for BoundedText<MAX_CHARS> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.0)
    }
}

/// A whole number from `MIN` to `MAX`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct BoundedCount<const MIN: u64, const MAX: u64>(u64);

impl<const MIN: u64, const MAX: u64> BoundedCount<MIN, MAX> {
    /// Keep `value` when it is from `MIN` to `MAX`.
    pub fn new(value: u64) -> Option<Self> {
        match (MIN..=MAX).contains(&value) {
            true => Some(Self(value)),
            false => None,
        }
    }

    pub fn get(self) -> u64 {
        self.0
    }
}

impl<const MIN: u64, const MAX: u64> Serialize for BoundedCount<MIN, MAX> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_u64(self.0)
    }
}
