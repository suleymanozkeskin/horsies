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

use chrono::{DateTime, Utc};
use serde_json::Value;

use perennial_core_model::wire::forms::feed_ops_kit::raise_unwritable;

use crate::operations::feed::{
    FeedEventRead, FeedReadAnswer, FeedReaderRegistered, FeedReaderRemoved, FeedStartAt,
    FeedWindow, ReadFeed, ReadFeedPosition, RegisterFeedReader, UnregisterFeedReader,
};
use crate::operations::wire::families::reads::MaxWait;
use perennial_core_model::core::defaults::{FEED_PAGE_EVENTS_MAXIMUM, TEXT_FORM_MAX_FEED_POSITION};
use perennial_core_model::core::frame_bounds::MAX_EVENT_WIRE_BYTES;
use perennial_core_model::core::id_texts::FeedPositionText;
use perennial_core_model::events::{decode_event, encode_event, AnyEvent, FeedNotice};
use perennial_core_model::refusal::CallField;
use perennial_core_model::wire::read::{ReadFailure, ReadWire, Reader, ShapeCause};
use perennial_core_model::wire::scalars::{Items, Text};
use perennial_core_model::wire::shape::{WireField, WireShape, WireType, WireVariant};
use perennial_core_model::wire::write::{WireOut, WriteWire};
use perennial_core_model::{wire_answer_rw, wire_request, wire_union_rw};
use perennial_core_store::feed::reader::{FeedMaxLag, FeedReaderName};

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
    max_wait: MaxWait => CallField::MaxWait,
});

wire_request!(ReadFeedPosition {});

wire_answer_rw!(FeedReaderRegistered {
    position: FeedPositionText = |answer| answer.position,
    already_registered: bool = |answer| answer.already_registered,
} reads FeedReaderRegistered { position, already_registered });

wire_answer_rw!(FeedReaderRemoved {
    already_absent: bool = |answer| answer.already_absent,
} reads FeedReaderRemoved { already_absent });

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

impl ReadWire for NoticeDocument {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        match decode_event(from.json()) {
            Ok(AnyEvent::FeedNotice(notice)) => Ok(Self(notice)),
            Err(_not_an_event) => Err(from.shape(ShapeCause::TextNotOfItsType)),
        }
    }
}

wire_answer_rw!(FeedEventRead {
    position: FeedPositionText = |event| event.position,
    at: DateTime<Utc> = |event| event.at,
    notice: NoticeDocument = |event| NoticeDocument(event.notice.clone()),
} reads FeedEventRead { position, at, notice: notice.0 });

wire_union_rw!(FeedReadAnswer, "kind", {
    FeedReadAnswer::Window(window) => "window" {
        events: Items<FeedEventRead, FEED_PAGE_EVENTS_MAXIMUM> = Items(window.events.clone()),
        last_position: FeedPositionText = window.last_position,
    } => FeedReadAnswer::Window(FeedWindow { events: events.0, last_position }),
    FeedReadAnswer::Empty { position } => "empty" {
        position: FeedPositionText = *position,
    } => FeedReadAnswer::Empty { position },
});
