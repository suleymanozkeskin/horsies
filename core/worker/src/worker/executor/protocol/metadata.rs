//! The reader of frame metadata: one field at a time, each checked, with the
//! path of the field in every error.

use std::fmt;

use chrono::{DateTime, SecondsFormat, Utc};
use uuid::Uuid;

use super::PROTOCOL_VERSION;
use perennial_core_model::core::bounded_values::{BoundedCount, BoundedText};
use perennial_core_model::core::codec::{
    read_borrowed_json, BorrowedJson, BorrowedNumber, BorrowedObject, StrictJsonError,
};
use perennial_core_model::core::frame_bounds::{MAX_EVENTS_PER_FRAME, MAX_EVENT_WIRE_BYTES};
use perennial_core_model::core::reported_work::{DispatchNumber, RssMb, RssReading};

/// The longest text of an unknown kind that an error repeats.
const MAX_KIND_ECHO_CHARS: usize = 64;

/// The most arrays and objects inside each other that the reader follows in
/// the metadata of a frame. Engine tuning: no frame of this protocol has more
/// than some 6, so the value decides only which refusal a broken frame gets.
/// The reader calls itself for each level, so it also bounds its call stack.
const METADATA_LEVELS: usize = 16;

/// The type a field must have.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExpectedType {
    Text,
    WholeNumber,
    Number,
    Flag,
    Object,
    ListOfText,
    ListOfObjects,
    TaskId,
    Rfc3339Time,
}

impl fmt::Display for ExpectedType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let text = match self {
            Self::Text => "text",
            Self::WholeNumber => "a whole number",
            Self::Number => "a number or null",
            Self::Flag => "true or false",
            Self::Object => "an object",
            Self::ListOfText => "a list of texts",
            Self::ListOfObjects => "a list of objects",
            Self::TaskId => "a UUID text",
            Self::Rfc3339Time => "an RFC 3339 time",
        };
        f.write_str(text)
    }
}

/// The bytes are not a valid frame of the expected direction. The reader
/// kills a child that sends one; a child exits with the bad-frame code.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum MalformedFrame {
    #[error("the frame metadata is not strict JSON: {0}")]
    MetadataNotJson(StrictJsonError),
    #[error("the frame metadata is not a JSON object")]
    MetadataNotObject,
    #[error("field '{field}' is missing")]
    MissingField { field: String },
    #[error("field '{field}' is not {expected}")]
    WrongType {
        field: String,
        expected: ExpectedType,
    },
    #[error("field '{field}' is out of its bounds")]
    OutOfBounds { field: String },
    #[error("field '{field}' names an unknown kind '{kind}'")]
    UnknownKind {
        field: String,
        kind: BoundedText<MAX_KIND_ECHO_CHARS>,
    },
    #[error("field '{field}' is not part of this frame")]
    UnknownField { field: String },
    #[error("the frame body is not UTF-8 from byte {valid_up_to}")]
    BodyNotUtf8 { valid_up_to: usize },
    #[error("a '{kind}' frame or end carries no body, but {body_bytes} bytes came")]
    UnexpectedBody {
        kind: &'static str,
        body_bytes: usize,
    },
    /// The body of a value is not the text of a user value.
    #[error("the value in the frame body is refused: {0}")]
    ValueRefused(StrictJsonError),
    #[error("the error in the frame body does not read: {detail}")]
    ErrorNotReadable { detail: String },
    #[error("field '{field}': {rule}")]
    BrokenRule { field: String, rule: &'static str },
    #[error("the body of an events frame is not strict JSON: {0}")]
    EventsBodyNotJson(StrictJsonError),
    #[error("the body of an events frame is not a JSON array")]
    EventsBodyNotArray,
    #[error(
        "an events frame carries 1 to {max} events, not {count}",
        max = MAX_EVENTS_PER_FRAME
    )]
    EventCount { count: usize },
    #[error(
        "event {index} of an events frame has {bytes} bytes; the bound is {max}",
        max = MAX_EVENT_WIRE_BYTES
    )]
    EventOverBound { index: usize, bytes: usize },
}

/// The protocol version that a peer named.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReceivedProtocol {
    /// The frame has no `protocol` field: a version-1 peer.
    NotNamed,
    Named(u64),
}

impl fmt::Display for ReceivedProtocol {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotNamed => f.write_str("no version (version 1)"),
            Self::Named(version) => write!(f, "version {version}"),
        }
    }
}

/// The peer speaks another protocol version than this build.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the peer speaks protocol {received}; this build speaks version {PROTOCOL_VERSION}")]
pub struct ProtocolMismatch {
    pub received: ReceivedProtocol,
}

/// Parse frame metadata: strict JSON (no repeated key, no `NaN`), one object.
/// Its texts are parts of `meta`.
pub(super) fn parse_metadata(meta: &[u8]) -> Result<BorrowedObject<'_>, MalformedFrame> {
    match read_borrowed_json(meta, METADATA_LEVELS).map_err(MalformedFrame::MetadataNotJson)? {
        BorrowedJson::Object(object) => Ok(object),
        BorrowedJson::Null
        | BorrowedJson::Bool(_)
        | BorrowedJson::Number(_)
        | BorrowedJson::Text(_)
        | BorrowedJson::Array(_) => Err(MalformedFrame::MetadataNotObject),
    }
}

/// The body as UTF-8 text, without a copy.
pub(super) fn text_body(body: Vec<u8>) -> Result<String, MalformedFrame> {
    String::from_utf8(body).map_err(|error| MalformedFrame::BodyNotUtf8 {
        valid_up_to: error.utf8_error().valid_up_to(),
    })
}

/// Refuse a body on a frame or an end of kind `kind`, which carries none.
pub(super) fn no_body(kind: &'static str, body: &[u8]) -> Result<(), MalformedFrame> {
    match body.is_empty() {
        true => Ok(()),
        false => Err(MalformedFrame::UnexpectedBody {
            kind,
            body_bytes: body.len(),
        }),
    }
}

/// A time as RFC 3339 text in UTC with every sub-second digit it has, so the
/// peer reads the exact value. Pure.
pub(super) fn time_text(time: &DateTime<Utc>) -> String {
    time.to_rfc3339_opts(SecondsFormat::AutoSi, true)
}

/// The protocol version that a frame names, compared with this build.
pub(super) fn check_protocol(metadata: &BorrowedObject<'_>) -> Result<(), ProtocolCheck> {
    match metadata.get("protocol") {
        None => Err(ProtocolCheck::Mismatch(ProtocolMismatch {
            received: ReceivedProtocol::NotNamed,
        })),
        Some(BorrowedJson::Number(BorrowedNumber::Whole(version))) => {
            match *version == u64::from(PROTOCOL_VERSION) {
                true => Ok(()),
                false => Err(ProtocolCheck::Mismatch(ProtocolMismatch {
                    received: ReceivedProtocol::Named(*version),
                })),
            }
        }
        Some(
            BorrowedJson::Null
            | BorrowedJson::Bool(_)
            | BorrowedJson::Number(_)
            | BorrowedJson::Text(_)
            | BorrowedJson::Array(_)
            | BorrowedJson::Object(_),
        ) => Err(ProtocolCheck::Malformed(MalformedFrame::WrongType {
            field: "protocol".to_owned(),
            expected: ExpectedType::WholeNumber,
        })),
    }
}

/// The result of [`check_protocol`] when it does not pass.
pub(super) enum ProtocolCheck {
    Mismatch(ProtocolMismatch),
    Malformed(MalformedFrame),
}

/// Where an object stands in the metadata. A good frame makes no text of it.
#[derive(Debug, Clone, Copy)]
enum Place<'a> {
    /// The object that the metadata is.
    Root,
    /// The field `key` of the object at `outer`.
    Field { outer: &'a Place<'a>, key: &'a str },
    /// The item `index` of the list in the field `key` of the object at `outer`.
    Item {
        outer: &'a Place<'a>,
        key: &'a str,
        index: usize,
    },
}

impl Place<'_> {
    /// The path of the field `key` of the object at this place, for the text of
    /// an error: `key` in the root, else `outer.key` or `outer[index].key`. Pure.
    fn path_of(&self, key: &str) -> String {
        match self {
            Self::Root => key.to_owned(),
            Self::Field { outer, key: own } => format!("{}.{key}", outer.path_of(own)),
            Self::Item {
                outer,
                key: own,
                index,
            } => format!("{}[{index}].{key}", outer.path_of(own)),
        }
    }
}

/// The size in MiB that `number` states, or `None` for a whole number that has
/// no place in 64 bits. Pure.
fn mebibytes(number: BorrowedNumber) -> Option<f64> {
    match number {
        BorrowedNumber::Whole(whole) => Some(whole as f64),
        BorrowedNumber::Negative(whole) => Some(whole as f64),
        BorrowedNumber::Float(float) => Some(float),
        BorrowedNumber::WiderThan64Bits => None,
    }
}

/// The fields of one metadata object, and its place for errors.
pub(super) struct Fields<'a> {
    object: &'a BorrowedObject<'a>,
    place: Place<'a>,
}

impl<'a> Fields<'a> {
    pub fn root(metadata: &'a BorrowedObject<'a>) -> Self {
        Self {
            object: metadata,
            place: Place::Root,
        }
    }

    fn field_path(&self, key: &str) -> String {
        self.place.path_of(key)
    }

    fn wrong_type(&self, key: &str, expected: ExpectedType) -> MalformedFrame {
        MalformedFrame::WrongType {
            field: self.field_path(key),
            expected,
        }
    }

    pub(super) fn out_of_bounds(&self, key: &str) -> MalformedFrame {
        MalformedFrame::OutOfBounds {
            field: self.field_path(key),
        }
    }

    pub(super) fn broken_rule(&self, key: &str, rule: &'static str) -> MalformedFrame {
        MalformedFrame::BrokenRule {
            field: self.field_path(key),
            rule,
        }
    }

    /// The names of the fields, for an object whose names are data.
    pub fn keys(&self) -> impl Iterator<Item = &'a str> {
        self.object.names()
    }

    /// Refuse every field outside `allowed`.
    pub(super) fn only(&self, allowed: &[&str]) -> Result<(), MalformedFrame> {
        match self.object.names().find(|key| !allowed.contains(key)) {
            None => Ok(()),
            Some(key) => Err(MalformedFrame::UnknownField {
                field: self.field_path(key),
            }),
        }
    }

    /// The fields of `object`, the value of the field `key` of this one.
    fn inner<'inner>(
        &'inner self,
        object: &'inner BorrowedObject<'inner>,
        key: &'inner str,
    ) -> Fields<'inner> {
        Fields {
            object,
            place: Place::Field {
                outer: &self.place,
                key,
            },
        }
    }

    fn value(&self, key: &str) -> Result<&'a BorrowedJson<'a>, MalformedFrame> {
        self.object
            .get(key)
            .ok_or_else(|| MalformedFrame::MissingField {
                field: self.field_path(key),
            })
    }

    pub fn text(&self, key: &str) -> Result<&'a str, MalformedFrame> {
        match self.value(key)? {
            BorrowedJson::Text(text) => Ok(text),
            BorrowedJson::Null
            | BorrowedJson::Bool(_)
            | BorrowedJson::Number(_)
            | BorrowedJson::Array(_)
            | BorrowedJson::Object(_) => Err(self.wrong_type(key, ExpectedType::Text)),
        }
    }

    pub(super) fn owned_text(&self, key: &str) -> Result<String, MalformedFrame> {
        self.text(key).map(str::to_owned)
    }

    pub fn bounded_text<const MAX_CHARS: usize>(
        &self,
        key: &str,
    ) -> Result<BoundedText<MAX_CHARS>, MalformedFrame> {
        BoundedText::new(self.owned_text(key)?).map_err(|_| self.out_of_bounds(key))
    }

    /// The `kind` of this object.
    pub fn kind(&self) -> Result<&'a str, MalformedFrame> {
        self.text("kind")
    }

    /// The error for a `kind` that is not one of the known kinds.
    pub(super) fn unknown_kind(&self, kind: &str) -> MalformedFrame {
        MalformedFrame::UnknownKind {
            field: self.field_path("kind"),
            kind: BoundedText::cut(kind),
        }
    }

    pub fn whole(&self, key: &str) -> Result<u64, MalformedFrame> {
        match self.value(key)? {
            BorrowedJson::Number(BorrowedNumber::Whole(whole)) => Ok(*whole),
            BorrowedJson::Number(BorrowedNumber::Negative(_)) => Err(self.out_of_bounds(key)),
            BorrowedJson::Number(BorrowedNumber::WiderThan64Bits | BorrowedNumber::Float(_)) => {
                Err(self.wrong_type(key, ExpectedType::WholeNumber))
            }
            BorrowedJson::Null
            | BorrowedJson::Bool(_)
            | BorrowedJson::Text(_)
            | BorrowedJson::Array(_)
            | BorrowedJson::Object(_) => Err(self.wrong_type(key, ExpectedType::WholeNumber)),
        }
    }

    pub(super) fn bounded_count<const MIN: u64, const MAX: u64>(
        &self,
        key: &str,
    ) -> Result<BoundedCount<MIN, MAX>, MalformedFrame> {
        BoundedCount::new(self.whole(key)?).ok_or_else(|| self.out_of_bounds(key))
    }

    pub fn dispatch(&self, key: &str) -> Result<DispatchNumber, MalformedFrame> {
        DispatchNumber::new(self.whole(key)?).ok_or_else(|| self.out_of_bounds(key))
    }

    pub fn flag(&self, key: &str) -> Result<bool, MalformedFrame> {
        match self.value(key)? {
            BorrowedJson::Bool(flag) => Ok(*flag),
            BorrowedJson::Null
            | BorrowedJson::Number(_)
            | BorrowedJson::Text(_)
            | BorrowedJson::Array(_)
            | BorrowedJson::Object(_) => Err(self.wrong_type(key, ExpectedType::Flag)),
        }
    }

    pub(super) fn text_list(&self, key: &str) -> Result<Vec<String>, MalformedFrame> {
        let BorrowedJson::Array(items) = self.value(key)? else {
            return Err(self.wrong_type(key, ExpectedType::ListOfText));
        };
        items
            .iter()
            .map(|item| match item {
                BorrowedJson::Text(text) => Ok(text.clone().into_owned()),
                BorrowedJson::Null
                | BorrowedJson::Bool(_)
                | BorrowedJson::Number(_)
                | BorrowedJson::Array(_)
                | BorrowedJson::Object(_) => Err(self.wrong_type(key, ExpectedType::ListOfText)),
            })
            .collect()
    }

    /// A list of texts, each at most `MAX_CHARS` characters.
    pub(super) fn bounded_text_list<const MAX_CHARS: usize>(
        &self,
        key: &str,
    ) -> Result<Vec<BoundedText<MAX_CHARS>>, MalformedFrame> {
        self.text_list(key)?
            .into_iter()
            .map(|text| BoundedText::new(text).map_err(|_| self.out_of_bounds(key)))
            .collect()
    }

    /// The `rss_mb` field: a finite number from 0, or `null` when the child
    /// could not read it.
    pub fn rss(&self, key: &str) -> Result<RssReading, MalformedFrame> {
        match self.value(key)? {
            BorrowedJson::Null => Ok(RssReading::Unreadable),
            BorrowedJson::Number(number) => match mebibytes(*number).and_then(RssMb::new) {
                Some(rss) => Ok(RssReading::Mb(rss)),
                None => Err(self.out_of_bounds(key)),
            },
            BorrowedJson::Bool(_)
            | BorrowedJson::Text(_)
            | BorrowedJson::Array(_)
            | BorrowedJson::Object(_) => Err(self.wrong_type(key, ExpectedType::Number)),
        }
    }

    pub fn task_id(&self, key: &str) -> Result<Uuid, MalformedFrame> {
        Uuid::parse_str(self.text(key)?).map_err(|_| self.wrong_type(key, ExpectedType::TaskId))
    }

    pub fn time(&self, key: &str) -> Result<DateTime<Utc>, MalformedFrame> {
        DateTime::parse_from_rfc3339(self.text(key)?)
            .map(|time| time.with_timezone(&Utc))
            .map_err(|_| self.wrong_type(key, ExpectedType::Rfc3339Time))
    }

    /// The objects of the list in field `key`, each with its place
    /// (`key[index]`).
    pub(super) fn objects<'inner>(
        &'inner self,
        key: &'inner str,
    ) -> Result<Vec<Fields<'inner>>, MalformedFrame> {
        let BorrowedJson::Array(items) = self.value(key)? else {
            return Err(self.wrong_type(key, ExpectedType::ListOfObjects));
        };
        items
            .iter()
            .enumerate()
            .map(|(index, item)| match item {
                BorrowedJson::Object(object) => Ok(Fields {
                    object,
                    place: Place::Item {
                        outer: &self.place,
                        key,
                        index,
                    },
                }),
                BorrowedJson::Null
                | BorrowedJson::Bool(_)
                | BorrowedJson::Number(_)
                | BorrowedJson::Text(_)
                | BorrowedJson::Array(_) => Err(self.wrong_type(key, ExpectedType::ListOfObjects)),
            })
            .collect()
    }

    /// The number of items of the list in field `key`.
    pub(super) fn list_len(&self, key: &str) -> Result<usize, MalformedFrame> {
        match self.value(key)? {
            BorrowedJson::Array(items) => Ok(items.len()),
            BorrowedJson::Null
            | BorrowedJson::Bool(_)
            | BorrowedJson::Number(_)
            | BorrowedJson::Text(_)
            | BorrowedJson::Object(_) => Err(self.wrong_type(key, ExpectedType::ListOfObjects)),
        }
    }

    /// The object in field `key`, with its place.
    pub(super) fn object<'inner>(
        &'inner self,
        key: &'inner str,
    ) -> Result<Fields<'inner>, MalformedFrame> {
        match self.value(key)? {
            BorrowedJson::Object(object) => Ok(self.inner(object, key)),
            BorrowedJson::Null
            | BorrowedJson::Bool(_)
            | BorrowedJson::Number(_)
            | BorrowedJson::Text(_)
            | BorrowedJson::Array(_) => Err(self.wrong_type(key, ExpectedType::Object)),
        }
    }

    /// An optional object in field `key`: `null` gives `None`, an object gives `Some`.
    pub(super) fn optional_object<'inner>(
        &'inner self,
        key: &'inner str,
    ) -> Result<Option<Fields<'inner>>, MalformedFrame> {
        match self.value(key)? {
            BorrowedJson::Null => Ok(None),
            BorrowedJson::Object(object) => Ok(Some(self.inner(object, key))),
            BorrowedJson::Bool(_)
            | BorrowedJson::Number(_)
            | BorrowedJson::Text(_)
            | BorrowedJson::Array(_) => Err(self.wrong_type(key, ExpectedType::Object)),
        }
    }

    /// A strictly positive signed 64-bit integer (`>= 1`).
    pub(super) fn positive_i64(&self, key: &str) -> Result<i64, MalformedFrame> {
        let raw = self.whole(key)?;
        if raw == 0 {
            return Err(self.out_of_bounds(key));
        }
        i64::try_from(raw).map_err(|_| self.out_of_bounds(key))
    }

    /// A strictly positive signed 32-bit integer (`>= 1`).
    pub(super) fn positive_i32(&self, key: &str) -> Result<i32, MalformedFrame> {
        let raw = self.whole(key)?;
        if raw == 0 {
            return Err(self.out_of_bounds(key));
        }
        i32::try_from(raw).map_err(|_| self.out_of_bounds(key))
    }

    /// A strictly positive signed 16-bit integer (`>= 1`).
    pub(super) fn positive_i16(&self, key: &str) -> Result<i16, MalformedFrame> {
        let raw = self.whole(key)?;
        if raw == 0 {
            return Err(self.out_of_bounds(key));
        }
        i16::try_from(raw).map_err(|_| self.out_of_bounds(key))
    }

    /// A non-negative signed 16-bit integer (`>= 0`).
    pub(super) fn non_negative_i16(&self, key: &str) -> Result<i16, MalformedFrame> {
        i16::try_from(self.whole(key)?).map_err(|_| self.out_of_bounds(key))
    }

    /// An optional RFC 3339 time (`null` or a time).
    pub(super) fn optional_time(&self, key: &str) -> Result<Option<DateTime<Utc>>, MalformedFrame> {
        match self.value(key)? {
            BorrowedJson::Null => Ok(None),
            BorrowedJson::Bool(_)
            | BorrowedJson::Number(_)
            | BorrowedJson::Text(_)
            | BorrowedJson::Array(_)
            | BorrowedJson::Object(_) => Ok(Some(self.time(key)?)),
        }
    }

    /// A non-negative signed 32-bit integer (`>= 0`).
    pub(super) fn non_negative_i32(&self, key: &str) -> Result<i32, MalformedFrame> {
        i32::try_from(self.whole(key)?).map_err(|_| self.out_of_bounds(key))
    }

    /// An optional strictly positive signed 64-bit integer (`null` or `>= 1`).
    pub(super) fn optional_positive_i64(&self, key: &str) -> Result<Option<i64>, MalformedFrame> {
        match self.value(key)? {
            BorrowedJson::Null => Ok(None),
            BorrowedJson::Bool(_)
            | BorrowedJson::Number(_)
            | BorrowedJson::Text(_)
            | BorrowedJson::Array(_)
            | BorrowedJson::Object(_) => Ok(Some(self.positive_i64(key)?)),
        }
    }

    /// An optional strictly positive signed 32-bit integer (`null` or `>= 1`).
    pub(super) fn optional_positive_i32(&self, key: &str) -> Result<Option<i32>, MalformedFrame> {
        match self.value(key)? {
            BorrowedJson::Null => Ok(None),
            BorrowedJson::Bool(_)
            | BorrowedJson::Number(_)
            | BorrowedJson::Text(_)
            | BorrowedJson::Array(_)
            | BorrowedJson::Object(_) => Ok(Some(self.positive_i32(key)?)),
        }
    }

    /// Whether the member `key` is `null`.
    pub fn is_null(&self, key: &str) -> Result<bool, MalformedFrame> {
        Ok(matches!(self.value(key)?, BorrowedJson::Null))
    }

    /// An optional dispatch number (`null` or `>= 1`).
    pub(super) fn optional_dispatch(
        &self,
        key: &str,
    ) -> Result<Option<DispatchNumber>, MalformedFrame> {
        match self.value(key)? {
            BorrowedJson::Null => Ok(None),
            BorrowedJson::Bool(_)
            | BorrowedJson::Number(_)
            | BorrowedJson::Text(_)
            | BorrowedJson::Array(_)
            | BorrowedJson::Object(_) => Ok(Some(self.dispatch(key)?)),
        }
    }
}
