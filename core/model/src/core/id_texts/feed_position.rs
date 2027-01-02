//! The text form of a position in the event feed.

use super::envelope::{decode_text_form, encode_text_form, TextFormError, TextFormKind};

/// How far inside its group a feed position stands.
///
/// The order is the order of the feed: every `Event` of a group comes before
/// the `EndOfGroup` of the same group.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum FeedPositionWithin {
    /// The event at `index` (0-based) of the group is the last one read; later
    /// events of the same group follow.
    Event { index: u16 },
    /// Every event of the group is read: the next one is in the next group.
    EndOfGroup,
}

/// Opaque text form for a sequenced event feed position (`FeedPosition`): the
/// group and the place inside it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct FeedPositionText {
    pub group: i64,
    pub within: FeedPositionWithin,
}

/// The payload tag of [`FeedPositionWithin::Event`].
const FEED_POSITION_TAG_EVENT: u8 = 1;
/// The payload tag of [`FeedPositionWithin::EndOfGroup`].
const FEED_POSITION_TAG_END_OF_GROUP: u8 = 2;
/// The payload bytes of a feed position: group 8, tag 1, event index 2.
const FEED_POSITION_PAYLOAD_BYTES: usize = 11;

impl FeedPositionText {
    /// The position after the last event of `group`.
    pub const fn end_of_group(group: i64) -> Self {
        Self {
            group,
            within: FeedPositionWithin::EndOfGroup,
        }
    }

    pub fn to_text(self) -> Result<String, TextFormError> {
        let (tag, index) = match self.within {
            FeedPositionWithin::Event { index } => (FEED_POSITION_TAG_EVENT, index),
            FeedPositionWithin::EndOfGroup => (FEED_POSITION_TAG_END_OF_GROUP, 0),
        };
        let mut payload = Vec::with_capacity(FEED_POSITION_PAYLOAD_BYTES);
        payload.extend_from_slice(&self.group.to_be_bytes());
        payload.push(tag);
        payload.extend_from_slice(&index.to_be_bytes());
        encode_text_form(TextFormKind::FeedPosition, &payload)
    }

    pub fn parse(text: &str) -> Result<Self, TextFormError> {
        let malformed = |reason: &'static str| TextFormError::Malformed {
            expected: TextFormKind::FeedPosition,
            reason,
        };
        let bytes = decode_text_form(TextFormKind::FeedPosition, text)?;
        let payload: [u8; FEED_POSITION_PAYLOAD_BYTES] = bytes
            .try_into()
            .map_err(|_| malformed("feed position payload must be 11 bytes"))?;
        let mut group_bytes = [0_u8; 8];
        group_bytes.copy_from_slice(&payload[..8]);
        let index = u16::from_be_bytes([payload[9], payload[10]]);
        let within = match payload[8] {
            FEED_POSITION_TAG_EVENT => FeedPositionWithin::Event { index },
            FEED_POSITION_TAG_END_OF_GROUP if index == 0 => FeedPositionWithin::EndOfGroup,
            FEED_POSITION_TAG_END_OF_GROUP => {
                return Err(malformed(
                    "an end-of-group feed position has no event index",
                ))
            }
            _ => return Err(malformed("feed position tag is not 1 or 2")),
        };
        Ok(Self {
            group: i64::from_be_bytes(group_bytes),
            within,
        })
    }
}
