//! The feed position and its text form.
//!
//! A position names one event of the feed: the group of the event (the events
//! of one write statement are one group, numbered from 1) and the place of the
//! event inside the group. A reader that saves the position of an event and
//! passes it back as `after` resumes at the next event, also when the event
//! is in the middle of a group. The position after the last event of a group
//! is the end of the group. Group 0 at its end is "before the first group": a
//! reader that stands there has read nothing.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use perennial_core_model::core::id_texts::{FeedPositionText, FeedPositionWithin, TextFormError};

/// A feed position: the group number and the place inside the group.
///
/// The order is the order of the feed (group first, then the events of the
/// group, then the end of the group).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct FeedPosition {
    group: i64,
    within: FeedPositionWithin,
}

/// Why the text of a position is refused.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub(crate) enum FeedPositionTextError {
    /// The text is not a feed position text form (wrong prefix, kind, size,
    /// format or checksum).
    #[error(transparent)]
    Form(#[from] TextFormError),
    /// The text decodes to a negative group number: no writer made it.
    #[error("the feed position text holds the negative group number {value}")]
    Negative { value: i64 },
}

/// A negative number as a group of a position.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("a feed position group is 0 or more, not {value}")]
pub(crate) struct NegativePosition {
    pub value: i64,
}

impl FeedPosition {
    #[cfg(any(test, feature = "test-support"))]
    /// The position before the first group.
    pub(crate) const BEFORE_THE_FIRST: FeedPosition = FeedPosition {
        group: 0,
        within: FeedPositionWithin::EndOfGroup,
    };

    /// The position after the last event of group `group`. Pure.
    pub(crate) fn end_of_group(group: i64) -> Result<FeedPosition, NegativePosition> {
        if group < 0 {
            return Err(NegativePosition { value: group });
        }
        Ok(FeedPosition {
            group,
            within: FeedPositionWithin::EndOfGroup,
        })
    }

    /// The position of the event at `index` (0-based) of group `group`. Pure.
    pub(crate) fn of_event(group: i64, index: u16) -> Result<FeedPosition, NegativePosition> {
        if group < 0 {
            return Err(NegativePosition { value: group });
        }
        Ok(FeedPosition {
            group,
            within: FeedPositionWithin::Event { index },
        })
    }

    /// The group of the position.
    pub(crate) const fn group(self) -> i64 {
        self.group
    }

    /// The place inside the group.
    pub(crate) const fn within(self) -> FeedPositionWithin {
        self.within
    }

    /// The first group that holds an event after this position: the group
    /// itself when the position is in the middle of it, the next group when
    /// it is at the end of its group. This is also the group watermark that
    /// the reader row stores: retention keeps every group from it. Saturates
    /// at `i64::MAX`, which no counter reaches. Pure.
    pub(crate) const fn first_group_still_needed(self) -> i64 {
        match self.within {
            FeedPositionWithin::Event { .. } => self.group,
            FeedPositionWithin::EndOfGroup => self.group.saturating_add(1),
        }
    }

    /// How many events at the start of [`Self::first_group_still_needed`]
    /// are read already. Pure.
    pub(crate) fn events_read_in_first_group(self) -> usize {
        match self.within {
            FeedPositionWithin::Event { index } => usize::from(index) + 1,
            FeedPositionWithin::EndOfGroup => 0,
        }
    }

    /// The position of a parsed text form. Pure.
    pub(crate) fn from_form(form: FeedPositionText) -> Result<FeedPosition, NegativePosition> {
        match form.within {
            FeedPositionWithin::Event { index } => FeedPosition::of_event(form.group, index),
            FeedPositionWithin::EndOfGroup => FeedPosition::end_of_group(form.group),
        }
    }

    /// The text form value of the position.
    pub(crate) const fn to_form(self) -> FeedPositionText {
        FeedPositionText {
            group: self.group,
            within: self.within,
        }
    }

    /// The text form of the position.
    ///
    /// Errors: [`TextFormError`] when the form cannot be written (its size
    /// bound; none for any stored number).
    pub(crate) fn to_text(self) -> Result<String, TextFormError> {
        self.to_form().to_text()
    }

    /// The position of a text form. Pure.
    ///
    /// Errors: [`FeedPositionTextError`].
    pub(crate) fn parse(text: &str) -> Result<FeedPosition, FeedPositionTextError> {
        let form = FeedPositionText::parse(text)?;
        FeedPosition::from_form(form).map_err(|negative| FeedPositionTextError::Negative {
            value: negative.value,
        })
    }
}

impl std::fmt::Display for FeedPosition {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.within {
            FeedPositionWithin::Event { index } => write!(formatter, "{}.{index}", self.group),
            FeedPositionWithin::EndOfGroup => write!(formatter, "{}", self.group),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_events_of_a_group_come_before_its_end_and_before_the_next_group() {
        let first = FeedPosition::of_event(7, 0).expect("position");
        let last = FeedPosition::of_event(7, 999).expect("position");
        let end = FeedPosition::end_of_group(7).expect("position");
        let next = FeedPosition::of_event(8, 0).expect("position");
        assert!(first < last && last < end && end < next);
        assert!(FeedPosition::BEFORE_THE_FIRST < first);
    }

    #[test]
    fn a_position_in_a_group_needs_its_group_and_one_at_its_end_needs_the_next() {
        let middle = FeedPosition::of_event(7, 4).expect("position");
        assert_eq!(middle.first_group_still_needed(), 7);
        assert_eq!(middle.events_read_in_first_group(), 5);
        let end = FeedPosition::end_of_group(7).expect("position");
        assert_eq!(end.first_group_still_needed(), 8);
        assert_eq!(end.events_read_in_first_group(), 0);
    }

    #[test]
    fn a_position_round_trips_its_text_and_a_negative_group_is_refused() {
        for position in [
            FeedPosition::of_event(3, 41).expect("position"),
            FeedPosition::end_of_group(3).expect("position"),
            FeedPosition::BEFORE_THE_FIRST,
        ] {
            let text = position.to_text().expect("text");
            assert_eq!(FeedPosition::parse(&text), Ok(position));
        }
        let negative = FeedPositionText::end_of_group(-1).to_text().expect("text");
        assert_eq!(
            FeedPosition::parse(&negative),
            Err(FeedPositionTextError::Negative { value: -1 })
        );
        assert!(FeedPosition::end_of_group(-1).is_err());
        assert!(FeedPosition::of_event(-1, 0).is_err());
    }
}
