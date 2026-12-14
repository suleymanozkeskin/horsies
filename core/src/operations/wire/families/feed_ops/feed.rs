//! The feed calls on the wire: the reader name, the start, the lag, the
//! position text form, the wait of a read, and the answers with each event in
//! the JSON wire form of the event contract.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use chrono::{DateTime, Utc};
use serde_json::Value;

use super::kit::raise_unwritable;
use crate::broker::repeat::FeedPositionText;
use crate::catalog::InvalidCallCode;
use crate::core::defaults::{
    FEED_PAGE_EVENTS_MAXIMUM, FEED_READER_MIN_LAG_SECS, TEXT_FORM_MAX_FEED_POSITION,
};
use crate::events::{encode_event, AnyEvent, FeedNotice};
use crate::feed::reader::{
    FeedMaxLag, FeedMaxLagError, FeedReaderName, FeedReaderNameError, READER_NAME_MAX_BYTES,
};
use crate::operations::feed::{
    FeedEventRead, FeedReadAnswer, FeedReaderRegistered, FeedReaderRemoved, FeedStartAt, ReadFeed,
    ReadFeedPosition, RegisterFeedReader, UnregisterFeedReader,
};
use crate::operations::wire::read::{ReadFailure, ReadWire, Reader, ShapeCause};
use crate::operations::wire::scalars::{Items, Text};
use crate::operations::wire::shape::{
    WireField, WireShape, WireType, WireVariant, JSON_INTEGER_MAXIMUM,
};
use crate::operations::wire::write::{WireOut, WriteWire};
use crate::refusal::CallField;
use crate::worker::executor::protocol::MAX_EVENT_WIRE_BYTES;
use crate::{wire_answer, wire_request, wire_union};

impl WireShape for FeedReaderName {
    const SHAPE: WireType = WireType::Text {
        max_bytes: READER_NAME_MAX_BYTES,
    };
}

impl ReadWire for FeedReaderName {
    /// Errors: `TEXT_SIZE_OUT_OF_RANGE` for an empty name or a name above
    /// [`READER_NAME_MAX_BYTES`] bytes.
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        FeedReaderName::parse(from.text()?).map_err(|error| match error {
            FeedReaderNameError::Empty | FeedReaderNameError::TooLong { .. } => {
                from.refuse(InvalidCallCode::TextSizeOutOfRange, error.to_string())
            }
        })
    }
}

impl WriteWire for FeedReaderName {
    fn write(&self, _out: &mut WireOut) -> Value {
        Value::String(self.as_str().to_owned())
    }
}

/// The tag of a start after a position.
const START_AFTER: &str = "after";

impl WireShape for FeedStartAt {
    const SHAPE: WireType = WireType::Tagged {
        tag: "kind",
        variants: &[
            WireVariant {
                tag: "now",
                fields: &[],
            },
            WireVariant {
                tag: "oldest",
                fields: &[],
            },
            WireVariant {
                tag: START_AFTER,
                fields: &[WireField {
                    name: "position",
                    ty: <FeedPositionText as WireShape>::SHAPE,
                    presence: <FeedPositionText as WireShape>::PRESENCE,
                }],
            },
        ],
    };
}

impl ReadWire for FeedStartAt {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let kind = from.member("kind")?;
        match kind.text()? {
            "now" => from.only_members(&["kind"]).map(|()| FeedStartAt::Now),
            "oldest" => from.only_members(&["kind"]).map(|()| FeedStartAt::Oldest),
            START_AFTER => {
                from.only_members(&["kind", "position"])?;
                FeedPositionText::read(&from.member("position")?).map(FeedStartAt::After)
            }
            _ => Err(kind.shape(ShapeCause::VariantUnknown)),
        }
    }
}

impl WriteWire for FeedStartAt {
    fn write(&self, out: &mut WireOut) -> Value {
        let mut object = serde_json::Map::new();
        let (kind, position) = match self {
            FeedStartAt::Now => ("now", None),
            FeedStartAt::Oldest => ("oldest", None),
            FeedStartAt::After(position) => (START_AFTER, Some(position)),
        };
        object.insert("kind".to_owned(), Value::String(kind.to_owned()));
        if let Some(position) = position {
            object.insert("position".to_owned(), position.write(out));
        }
        Value::Object(object)
    }
}

/// The microseconds of one second.
const MICROS_PER_SECOND: i64 = 1_000_000;

impl WireShape for FeedMaxLag {
    const SHAPE: WireType = WireType::Micros {
        min: FEED_READER_MIN_LAG_SECS as i64 * MICROS_PER_SECOND,
        max: JSON_INTEGER_MAXIMUM,
    };
}

impl ReadWire for FeedMaxLag {
    /// A lag in microseconds. Errors: `DURATION_OUT_OF_RANGE` for a lag
    /// below one minute or a negative number.
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let refused = |detail: String| from.refuse(InvalidCallCode::DurationOutOfRange, detail);
        let micros = from
            .length_micros()?
            .map_err(|below| refused(format!("{below} microseconds are below zero")))?;
        FeedMaxLag::new(Duration::from_micros(micros)).map_err(|error| match error {
            FeedMaxLagError::BelowMinimum { .. } | FeedMaxLagError::OverStorageLimit { .. } => {
                refused(error.to_string())
            }
        })
    }
}

impl WriteWire for FeedMaxLag {
    fn write(&self, _out: &mut WireOut) -> Value {
        Value::from(i64::try_from(self.get().as_micros()).unwrap_or(i64::MAX))
    }
}

/// The longest wait of a feed read: above zero, no maximum but the JSON
/// integer range of its microseconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadWait(pub Duration);

impl WireShape for ReadWait {
    const SHAPE: WireType = WireType::Micros {
        min: 1,
        max: JSON_INTEGER_MAXIMUM,
    };
}

impl ReadWire for ReadWait {
    /// Errors: `DURATION_OUT_OF_RANGE` for a wait of zero or below.
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        match from.length_micros()? {
            Ok(micros) if micros >= 1 => Ok(Self(Duration::from_micros(micros))),
            Ok(micros) => Err(from.refuse(
                InvalidCallCode::DurationOutOfRange,
                format!("a read waits above zero microseconds, not {micros}"),
            )),
            Err(micros) => Err(from.refuse(
                InvalidCallCode::DurationOutOfRange,
                format!("a read waits above zero microseconds, not {micros}"),
            )),
        }
    }
}

impl WriteWire for ReadWait {
    fn write(&self, _out: &mut WireOut) -> Value {
        Value::from(i64::try_from(self.0.as_micros()).unwrap_or(i64::MAX))
    }
}

impl From<Duration> for ReadWait {
    fn from(wait: Duration) -> Self {
        Self(wait)
    }
}

impl From<ReadWait> for Duration {
    fn from(wait: ReadWait) -> Self {
        wait.0
    }
}

wire_request!(RegisterFeedReader {
    name: FeedReaderName => CallField::Name,
    start: FeedStartAt => CallField::Start,
    max_lag: FeedMaxLag => CallField::MaxLag,
});

wire_request!(UnregisterFeedReader {
    name: FeedReaderName => CallField::Name,
});

wire_request!(ReadFeed {
    name: FeedReaderName => CallField::Name,
    after: FeedPositionText => CallField::After,
    max_wait: ReadWait => CallField::MaxWait,
});

wire_request!(ReadFeedPosition {});

wire_answer!(FeedReaderRegistered {
    position: FeedPositionText = |answer| answer.position,
    already_registered: bool = |answer| answer.already_registered,
});

wire_answer!(FeedReaderRemoved {
    already_absent: bool = |answer| answer.already_absent,
});

/// One event of the feed in the JSON wire form of the event contract
/// (`[tag, field, ...]`), as the generated event decoder of each client
/// reads it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NoticeDocument(pub FeedNotice);

impl WireShape for NoticeDocument {
    const SHAPE: WireType = WireType::Document {
        name: "FeedNotice",
        max_bytes: MAX_EVENT_WIRE_BYTES,
    };
}

impl WriteWire for NoticeDocument {
    fn write(&self, _out: &mut WireOut) -> Value {
        match encode_event(&AnyEvent::FeedNotice(self.0.clone())) {
            Ok(wire) => wire,
            Err(_) => raise_unwritable(),
        }
    }
}

wire_answer!(FeedEventRead {
    position: FeedPositionText = |event| event.position,
    sequenced_at: DateTime<Utc> = |event| event.sequenced_at,
    notice: NoticeDocument = |event| NoticeDocument(event.notice.clone()),
});

wire_union!(FeedReadAnswer, "kind", {
    FeedReadAnswer::Window(window) => "window" {
        events: Items<FeedEventRead, FEED_PAGE_EVENTS_MAXIMUM> = Items(window.events.clone()),
        last_position: FeedPositionText = window.last_position,
    },
    FeedReadAnswer::Empty { position } => "empty" {
        position: FeedPositionText = *position,
    },
});
