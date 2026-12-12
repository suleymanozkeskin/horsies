//! The feed position and its text form.
//!
//! A position names one group of the feed: the events of one write statement
//! share it. Position 0 is "before the first group": a reader that stands at
//! 0 has read nothing. A reader that has read up to position `p` passes `p`
//! as `after` and gets the groups above it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::broker::repeat::{FeedPositionText, TextFormError};

/// A feed position: 0 (before the first group) or the position of a group.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct FeedPosition(i64);

/// Why the text of a position is refused.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub(crate) enum FeedPositionTextError {
    /// The text is not a feed position text form (wrong prefix, kind, size,
    /// format or checksum).
    #[error(transparent)]
    Form(#[from] TextFormError),
    /// The text decodes to a negative number: no writer made it.
    #[error("the feed position text holds the negative number {value}")]
    Negative { value: i64 },
}

/// A negative number as a position.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("a feed position is 0 or more, not {value}")]
pub(crate) struct NegativePosition {
    pub value: i64,
}

impl FeedPosition {
    /// The position before the first group.
    pub(crate) const BEFORE_THE_FIRST: FeedPosition = FeedPosition(0);

    /// The position of a stored number. Pure.
    pub(crate) fn from_stored(value: i64) -> Result<FeedPosition, NegativePosition> {
        if value < 0 {
            return Err(NegativePosition { value });
        }
        Ok(FeedPosition(value))
    }

    /// The stored number. Pure.
    pub(crate) const fn get(self) -> i64 {
        self.0
    }

    /// The position of the next group (the "next position" the reader row
    /// stores). Saturates at `i64::MAX`, which no counter reaches. Pure.
    pub(crate) const fn next_group(self) -> i64 {
        self.0.saturating_add(1)
    }

    /// The text form of the position.
    ///
    /// Errors: [`TextFormError`] when the form cannot be written (its size
    /// bound; none for any stored number).
    pub(crate) fn to_text(self) -> Result<String, TextFormError> {
        FeedPositionText(self.0).to_text()
    }

    /// The position of a text form. Pure.
    ///
    /// Errors: [`FeedPositionTextError`].
    pub(crate) fn parse(text: &str) -> Result<FeedPosition, FeedPositionTextError> {
        let FeedPositionText(value) = FeedPositionText::parse(text)?;
        FeedPosition::from_stored(value).map_err(|negative| FeedPositionTextError::Negative {
            value: negative.value,
        })
    }
}

impl std::fmt::Display for FeedPosition {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}", self.0)
    }
}
