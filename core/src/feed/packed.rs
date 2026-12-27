//! The packed feed event: the bytes of `perennial_feed_event(...)`, and the
//! decoder of a group row's `events` column.
//!
//! Layout of one event (big endian, the PostgreSQL binary forms):
//!
//! | bytes | field |
//! |---|---|
//! | 2 | kind (1 to 11) |
//! | 16 | subject (the zero UUID: none) |
//! | 16 | other (the zero UUID: none) |
//! | 2 | code |
//! | 2 | detail |
//! | 8 | number |
//! | 8 | at (`timestamptz`: microseconds since 2000-01-01 UTC) |
//! | 2 | data length (0 to 1,024) |
//! | n | data |
//! | 2 | reason length (0 to 1,024) |
//! | m | reason (UTF-8) |
//!
//! The head up to the data length is 54 bytes; with the two lengths the fixed
//! part is 58 bytes. One group holds 1 to 1,000 events, written by one
//! statement, in the statement's order.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::core::defaults::{
    FEED_EVENT_DATA_MAXIMUM, FEED_GROUP_EVENTS_MAXIMUM, FEED_REASON_MAXIMUM,
};

#[cfg(test)]
/// The bytes of one event without its data and its reason.
pub(crate) const FIXED_EVENT_BYTES: usize = 58;

#[cfg(test)]
/// The bytes of the head: kind, subject, other, code, detail, number, at.
const HEAD_BYTES: usize = 54;

#[cfg(test)]
/// The bytes of a length field.
const LENGTH_BYTES: usize = 2;

/// Microseconds from 1970-01-01 to 2000-01-01 (the PostgreSQL epoch).
const POSTGRES_EPOCH_OFFSET_MICROS: i64 = 946_684_800_000_000;

/// The kind of a packed event: the closed list of the feed (design 6.6). The
/// code 6 is retired: a consumed signal is a kind 8 event of the event kind 11.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum FeedEventKind {
    TaskRunSent,
    TaskRunEnded,
    AttemptSuperseded,
    WorkflowRunStarted,
    SignalReceived,
    WakeUpEnded,
    WorkflowRunEvent,
    ChildProcessIncident,
    ScheduleFireRefused,
    HeldCallRefused,
}

impl FeedEventKind {
    /// Every kind, in code order.
    pub(crate) const ALL: [Self; 10] = [
        Self::TaskRunSent,
        Self::TaskRunEnded,
        Self::AttemptSuperseded,
        Self::WorkflowRunStarted,
        Self::SignalReceived,
        Self::WakeUpEnded,
        Self::WorkflowRunEvent,
        Self::ChildProcessIncident,
        Self::ScheduleFireRefused,
        Self::HeldCallRefused,
    ];

    /// The stored code of the kind (the first two bytes of an event). Pure.
    pub(crate) const fn to_db_code(self) -> i16 {
        match self {
            Self::TaskRunSent => 1,
            Self::TaskRunEnded => 2,
            Self::AttemptSuperseded => 3,
            Self::WorkflowRunStarted => 4,
            Self::SignalReceived => 5,
            Self::WakeUpEnded => 7,
            Self::WorkflowRunEvent => 8,
            Self::ChildProcessIncident => 9,
            Self::ScheduleFireRefused => 10,
            Self::HeldCallRefused => 11,
        }
    }

    /// The kind of a stored code. `None`: no such kind. Pure.
    pub(crate) const fn from_db_code(code: i16) -> Option<Self> {
        match code {
            1 => Some(Self::TaskRunSent),
            2 => Some(Self::TaskRunEnded),
            3 => Some(Self::AttemptSuperseded),
            4 => Some(Self::WorkflowRunStarted),
            5 => Some(Self::SignalReceived),
            7 => Some(Self::WakeUpEnded),
            8 => Some(Self::WorkflowRunEvent),
            9 => Some(Self::ChildProcessIncident),
            10 => Some(Self::ScheduleFireRefused),
            11 => Some(Self::HeldCallRefused),
            _ => None,
        }
    }
}

/// One event as the writer packed it. The numeric fields keep their stored
/// meaning, which depends on the kind (design 6.6): the typed decoder of the
/// feed reads them.
///
/// `reason`: `None` when the stored length is 0. The packed form does not tell
/// an empty reason from no reason; no writer writes an empty reason (the
/// operator reason has 1 to 1,024 bytes).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PackedEvent {
    pub kind: FeedEventKind,
    pub subject: Option<Uuid>,
    pub other: Option<Uuid>,
    pub code: i16,
    pub detail: i16,
    pub number: i64,
    pub at: DateTime<Utc>,
    pub data: Vec<u8>,
    pub reason: Option<String>,
}

/// Why the bytes of a group do not decode. Nothing is read twice or guessed:
/// the group is refused as a whole.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub(crate) enum PackedDecodeError {
    #[error("a group states {event_count} events; a group holds 1 to {FEED_GROUP_EVENTS_MAXIMUM}")]
    EventCountOutOfRange { event_count: i16 },
    #[error(
        "event {event_index} needs {needed} bytes at byte {byte_offset}, and the group ends first"
    )]
    Truncated {
        event_index: usize,
        byte_offset: usize,
        needed: usize,
    },
    #[error("event {event_index} has the kind code {code}; the kinds are 1 to 11")]
    UnknownKind { event_index: usize, code: i16 },
    #[error("event {event_index} has a time of {micros} microseconds from 2000-01-01 outside the readable range")]
    TimeOutOfRange { event_index: usize, micros: i64 },
    #[error("event {event_index} states a data length of {length}; the length is 0 to {FEED_EVENT_DATA_MAXIMUM}")]
    DataLengthInvalid { event_index: usize, length: i16 },
    #[error("event {event_index} states a reason length of {length}; the length is 0 to {FEED_REASON_MAXIMUM}")]
    ReasonLengthInvalid { event_index: usize, length: i16 },
    #[error("the reason of event {event_index} is not UTF-8")]
    ReasonNotUtf8 { event_index: usize },
    #[error("{extra} bytes follow the {event_count} events of the group")]
    TrailingBytes { event_count: usize, extra: usize },
}

/// A cursor over the bytes of a group.
struct ByteCursor<'bytes> {
    bytes: &'bytes [u8],
    offset: usize,
    event_index: usize,
}

impl<'bytes> ByteCursor<'bytes> {
    fn take(&mut self, needed: usize) -> Result<&'bytes [u8], PackedDecodeError> {
        let end = self.offset.checked_add(needed);
        let slice = end.and_then(|end| self.bytes.get(self.offset..end));
        match slice {
            Some(slice) => {
                self.offset += needed;
                Ok(slice)
            }
            None => Err(PackedDecodeError::Truncated {
                event_index: self.event_index,
                byte_offset: self.offset,
                needed,
            }),
        }
    }

    fn take_array<const N: usize>(&mut self) -> Result<[u8; N], PackedDecodeError> {
        let slice = self.take(N)?;
        let mut array = [0_u8; N];
        array.copy_from_slice(slice);
        Ok(array)
    }

    fn uuid(&mut self) -> Result<Option<Uuid>, PackedDecodeError> {
        let id = Uuid::from_bytes(self.take_array::<16>()?);
        Ok((!id.is_nil()).then_some(id))
    }

    fn i16(&mut self) -> Result<i16, PackedDecodeError> {
        Ok(i16::from_be_bytes(self.take_array::<2>()?))
    }

    fn i64(&mut self) -> Result<i64, PackedDecodeError> {
        Ok(i64::from_be_bytes(self.take_array::<8>()?))
    }

    fn remaining(&self) -> usize {
        self.bytes.len() - self.offset
    }
}

/// The time of a stored `timestamptz` value. `None`: outside the readable
/// range (the infinities, or a year chrono cannot hold). Pure.
pub(crate) fn time_of_stored(micros_from_2000: i64) -> Option<DateTime<Utc>> {
    let from_1970 = micros_from_2000.checked_add(POSTGRES_EPOCH_OFFSET_MICROS)?;
    DateTime::from_timestamp_micros(from_1970)
}

#[cfg(test)]
/// The stored microseconds of a time. Pure.
fn micros_of_time(at: DateTime<Utc>) -> i64 {
    at.timestamp_micros() - POSTGRES_EPOCH_OFFSET_MICROS
}

fn decode_event(cursor: &mut ByteCursor<'_>) -> Result<PackedEvent, PackedDecodeError> {
    let event_index = cursor.event_index;
    let kind_code = cursor.i16()?;
    let kind = FeedEventKind::from_db_code(kind_code).ok_or(PackedDecodeError::UnknownKind {
        event_index,
        code: kind_code,
    })?;
    let subject = cursor.uuid()?;
    let other = cursor.uuid()?;
    let code = cursor.i16()?;
    let detail = cursor.i16()?;
    let number = cursor.i64()?;
    let micros = cursor.i64()?;
    let at = time_of_stored(micros).ok_or(PackedDecodeError::TimeOutOfRange {
        event_index,
        micros,
    })?;
    let data_length = cursor.i16()?;
    let data = match usize::try_from(data_length) {
        Ok(length) if length <= FEED_EVENT_DATA_MAXIMUM => cursor.take(length)?.to_vec(),
        Ok(_) | Err(_) => {
            return Err(PackedDecodeError::DataLengthInvalid {
                event_index,
                length: data_length,
            })
        }
    };
    let reason = decode_reason(cursor)?;
    Ok(PackedEvent {
        kind,
        subject,
        other,
        code,
        detail,
        number,
        at,
        data,
        reason,
    })
}

fn decode_reason(cursor: &mut ByteCursor<'_>) -> Result<Option<String>, PackedDecodeError> {
    let event_index = cursor.event_index;
    let length = cursor.i16()?;
    let length_usize = match usize::try_from(length) {
        Ok(value) if value <= FEED_REASON_MAXIMUM => value,
        Ok(_) | Err(_) => {
            return Err(PackedDecodeError::ReasonLengthInvalid {
                event_index,
                length,
            })
        }
    };
    if length_usize == 0 {
        return Ok(None);
    }
    let bytes = cursor.take(length_usize)?;
    let text =
        std::str::from_utf8(bytes).map_err(|_| PackedDecodeError::ReasonNotUtf8 { event_index })?;
    Ok(Some(text.to_owned()))
}

/// Decodes the `events` bytes of one group row that states `event_count`
/// events, in their order. Pure.
///
/// Errors: the closed list of [`PackedDecodeError`]; no event of a refused
/// group is returned.
pub(crate) fn decode_group(
    bytes: &[u8],
    event_count: i16,
) -> Result<Vec<PackedEvent>, PackedDecodeError> {
    let count = usize::try_from(event_count)
        .ok()
        .filter(|count| (1..=FEED_GROUP_EVENTS_MAXIMUM).contains(count))
        .ok_or(PackedDecodeError::EventCountOutOfRange { event_count })?;
    let mut cursor = ByteCursor {
        bytes,
        offset: 0,
        event_index: 0,
    };
    let mut events = Vec::with_capacity(count);
    for event_index in 0..count {
        cursor.event_index = event_index;
        events.push(decode_event(&mut cursor)?);
    }
    match cursor.remaining() {
        0 => Ok(events),
        extra => Err(PackedDecodeError::TrailingBytes {
            event_count: count,
            extra,
        }),
    }
}

#[cfg(test)]
/// Why an event cannot be packed.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub(crate) enum PackedEncodeError {
    #[error("the data of {length} bytes is over the maximum of {FEED_EVENT_DATA_MAXIMUM}")]
    DataTooLong { length: usize },
    #[error("the reason of {length} bytes is over the maximum of {FEED_REASON_MAXIMUM}")]
    ReasonTooLong { length: usize },
}

#[cfg(test)]
/// Packs one event as `perennial_feed_event(...)` does. Pure.
///
/// Errors: [`PackedEncodeError`] for a data element or a reason over its
/// maximum.
pub(crate) fn encode_event(event: &PackedEvent) -> Result<Vec<u8>, PackedEncodeError> {
    let reason_bytes = event.reason.as_deref().unwrap_or("").as_bytes();
    if event.data.len() > FEED_EVENT_DATA_MAXIMUM {
        return Err(PackedEncodeError::DataTooLong {
            length: event.data.len(),
        });
    }
    if reason_bytes.len() > FEED_REASON_MAXIMUM {
        return Err(PackedEncodeError::ReasonTooLong {
            length: reason_bytes.len(),
        });
    }
    let mut out = Vec::with_capacity(FIXED_EVENT_BYTES + event.data.len() + reason_bytes.len());
    out.extend_from_slice(&event.kind.to_db_code().to_be_bytes());
    out.extend_from_slice(event.subject.unwrap_or_else(Uuid::nil).as_bytes());
    out.extend_from_slice(event.other.unwrap_or_else(Uuid::nil).as_bytes());
    out.extend_from_slice(&event.code.to_be_bytes());
    out.extend_from_slice(&event.detail.to_be_bytes());
    out.extend_from_slice(&event.number.to_be_bytes());
    out.extend_from_slice(&micros_of_time(event.at).to_be_bytes());
    out.extend_from_slice(&length_field(event.data.len()));
    out.extend_from_slice(&event.data);
    out.extend_from_slice(&length_field(reason_bytes.len()));
    out.extend_from_slice(reason_bytes);
    debug_assert_eq!(
        out.len(),
        HEAD_BYTES + 2 * LENGTH_BYTES + event.data.len() + reason_bytes.len()
    );
    Ok(out)
}

#[cfg(test)]
/// A length of at most 1,024 as its two stored bytes. Pure.
fn length_field(length: usize) -> [u8; 2] {
    let bounded = u16::try_from(length).unwrap_or(u16::MAX);
    bounded.to_be_bytes()
}
