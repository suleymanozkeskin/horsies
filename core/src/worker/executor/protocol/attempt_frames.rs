//! The frames of the attempt relay (protocol version 13): a call that the
//! body of a task attempt makes, from its child to the worker parent, and the
//! reply of the parent.
//!
//! A task child opens no database connection. Each call of its attempt (an
//! output chunk, a published value, a read of a published value) travels as
//! one `attempt_call` frame in the wire form of the operation
//! ([`WireCall`]), and the answer returns as one `attempt_reply` frame
//! ([`WireReply`]).
//!
//! The body of each frame holds the metadata of the call or the reply and
//! then its value bytes, cut at the length that the frame metadata names.
//! The metadata of the call is JSON and is read once, by the operation.
//!
//! The frame names the run that makes the call: a run of a shared child by its
//! dispatch number, the run of an isolated child by its claim generation. It
//! carries no fence: the parent knows the worker id, the claim generation and
//! the tree root of each run that it holds, and takes them from there.
//!
//! Pure: no I/O.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use uuid::Uuid;

use super::header::{MAX_BODY_BYTES, MAX_META_BYTES};
use super::metadata::{Fields, MalformedFrame};
use super::values::DispatchNumber;
use crate::core::codec::check_json_bytes;
use crate::operations::wire::{WireCall, WireReply};

/// The most bytes of the metadata of one relayed call or reply: the bound of
/// the metadata of a frame.
pub const ATTEMPT_CALL_META_MAXIMUM: usize = MAX_META_BYTES as usize;

/// The most calls of one seat occupant that wait for a reply at once. A
/// further call waits in the child and sends nothing.
///
/// Measurement (`the_measurement_of_the_relay_constants`, PostgreSQL 18.2 on
/// the local host, a pool of 24 connections, calls that read one published
/// value): one occupant with 1, 2, 4, 8 and 16 calls in flight makes 2,900,
/// 5,700, 8,600, 12,800 and 13,700 calls per second. Four calls in flight
/// reach two thirds of the best rate and are half of
/// [`ATTEMPT_CALLS_IN_FLIGHT_PER_WORKER`]: no single seat can hold every place
/// of the worker, and the frames that wait in the parent for one seat stay
/// few.
pub const ATTEMPT_CALLS_IN_FLIGHT_PER_OCCUPANT: usize = 4;

/// The most relayed calls that the worker parent runs at once, for all its
/// children together: the size of its semaphore.
///
/// Measurement (same test; 200 occupants with 4 calls in flight each): with
/// 1, 2, 4, 6, 8, 12, 16 and 22 places the worker makes 3,200, 5,600, 9,300,
/// 10,400, 11,600, 12,700, 11,300 and 12,400 calls per second, and the
/// slowest call takes 7.8, 8.3, 10.4, 14.6, 19.3, 31.3, 27.7 and 35.8 ms.
/// Eight places reach 91 percent of the best rate. More places add at most 10
/// percent and double the slowest call, and they take connections that a
/// `begin`, the end batch and the beat may need. A worker pool smaller than
/// eight batch connections serves fewer calls at once: the others wait for a
/// batch checkout, which never takes the reserved connections.
pub const ATTEMPT_CALLS_IN_FLIGHT_PER_WORKER: usize = 8;

/// The number of one call on the link of one child, from 1. The child counts
/// up; the reply names the number of its call.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct AttemptCallId(u64);

impl AttemptCallId {
    /// The call number `number`, from 1.
    pub fn new(number: u64) -> Option<Self> {
        (number >= 1).then_some(Self(number))
    }

    /// The number as the frame carries it.
    pub fn get(self) -> u64 {
        self.0
    }

    /// The number after this one. A link makes fewer than `u64::MAX` calls
    /// in the life of one process.
    pub fn next(self) -> Self {
        Self(self.0.saturating_add(1))
    }

    /// The first number of a link.
    pub const FIRST: Self = Self(1);
}

/// The run that makes a call: the seat occupant of the child. Two attempts of
/// one task run are two occupants, also in the same child.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AttemptOccupant {
    /// The one run of an isolated child, as one claim of its task run: the
    /// child can run the next attempt of the same task run too, and a call that
    /// an attempt left behind in the process is no call of the next one.
    Isolated {
        task_id: Uuid,
        claim_generation: i64,
    },
    /// One run of a shared child. A child never gets a dispatch number twice.
    Shared {
        dispatch: DispatchNumber,
        task_id: Uuid,
    },
}

impl AttemptOccupant {
    /// The task run of the occupant.
    pub fn task_id(self) -> Uuid {
        match self {
            Self::Isolated { task_id, .. } | Self::Shared { task_id, .. } => task_id,
        }
    }

    /// The dispatch number of a shared occupant.
    pub fn dispatch(self) -> Option<DispatchNumber> {
        match self {
            Self::Isolated { .. } => None,
            Self::Shared { dispatch, .. } => Some(dispatch),
        }
    }

    /// The claim generation of an isolated occupant.
    pub fn claim_generation(self) -> Option<i64> {
        match self {
            Self::Isolated {
                claim_generation, ..
            } => Some(claim_generation),
            Self::Shared { .. } => None,
        }
    }
}

/// The most bytes of the metadata and the values of one relayed call together:
/// the bound of the body of a frame.
pub const ATTEMPT_CALL_BODY_MAXIMUM: usize = MAX_BODY_BYTES as usize;

/// Why a call does not travel in a frame. Nothing of it was sent.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CallNotFramed {
    #[error(transparent)]
    Metadata(CallMetaRefused),
    /// The metadata and the values are together over the bound of a body.
    #[error(
        "the metadata and the values of a relayed call are {bytes} bytes; the bound is {bound}"
    )]
    BodyOverBound { bytes: usize, bound: usize },
}

/// Why metadata is not the metadata of a relayed call.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CallMetaRefused {
    #[error(
        "the metadata of a relayed call is {bytes} bytes; the bound is {ATTEMPT_CALL_META_MAXIMUM}"
    )]
    OverBound { bytes: usize },
    #[error("the metadata of a relayed call is not strict JSON")]
    NotJson,
}

/// One call of a body, on its way to the parent. The body of its frame holds
/// the metadata of the call and then its values.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttemptCallFrame {
    pub call_id: AttemptCallId,
    pub occupant: AttemptOccupant,
    meta_len: usize,
    body: Vec<u8>,
}

impl AttemptCallFrame {
    /// The frame of `call` for `occupant`, as call number `call_id`.
    ///
    /// Errors: [`CallNotFramed`] when the metadata of the call is over the
    /// bound of a frame or is not strict JSON, or when the metadata and the
    /// values are together over [`ATTEMPT_CALL_BODY_MAXIMUM`]. Nothing is sent.
    pub fn new(
        call_id: AttemptCallId,
        occupant: AttemptOccupant,
        call: &WireCall,
    ) -> Result<Self, CallNotFramed> {
        Self::within(call_id, occupant, call, ATTEMPT_CALL_BODY_MAXIMUM)
    }

    /// [`Self::new`] for a body of at most `body_bound` bytes. The size is
    /// checked before a byte of the call is copied.
    pub(in crate::worker::executor) fn within(
        call_id: AttemptCallId,
        occupant: AttemptOccupant,
        call: &WireCall,
        body_bound: usize,
    ) -> Result<Self, CallNotFramed> {
        let meta_len = call.meta.len();
        let bytes = meta_len.saturating_add(call.values.len());
        if bytes > body_bound {
            return Err(CallNotFramed::BodyOverBound {
                bytes,
                bound: body_bound,
            });
        }
        let body = joined(&call.meta, &call.values);
        Self::of_body(call_id, occupant, meta_len, body).map_err(CallNotFramed::Metadata)
    }

    /// The frame whose body `body` holds `meta_len` bytes of metadata and
    /// then the values.
    fn of_body(
        call_id: AttemptCallId,
        occupant: AttemptOccupant,
        meta_len: usize,
        body: Vec<u8>,
    ) -> Result<Self, CallMetaRefused> {
        if meta_len > ATTEMPT_CALL_META_MAXIMUM {
            return Err(CallMetaRefused::OverBound { bytes: meta_len });
        }
        check_json_bytes(&body[..meta_len]).map_err(|_not_json| CallMetaRefused::NotJson)?;
        Ok(Self {
            call_id,
            occupant,
            meta_len,
            body,
        })
    }

    /// The call in its wire form.
    pub fn into_call(mut self) -> WireCall {
        let values = self.body.split_off(self.meta_len);
        WireCall {
            meta: self.body,
            values,
        }
    }

    /// The bytes of the metadata of the call.
    pub fn call_meta(&self) -> &[u8] {
        &self.body[..self.meta_len]
    }

    /// The bytes of the values of the call.
    pub fn call_values(&self) -> &[u8] {
        &self.body[self.meta_len..]
    }

    pub(super) fn meta_len(&self) -> usize {
        self.meta_len
    }

    pub(super) fn body(&self) -> &[u8] {
        &self.body
    }
}

/// What the parent answers to a call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AttemptReply {
    /// The call ended with an answer or a refusal of its operation.
    Reply(WireReply),
    /// The parent could not run the call: a defect of the call or of the
    /// parent, logged by the parent with its subject and cause.
    ParentDefect,
}

/// How a reply frame ends, on the wire.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ReplyKind {
    Answered,
    Refused,
    ParentDefect,
}

impl ReplyKind {
    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::Answered => "answered",
            Self::Refused => "refused",
            Self::ParentDefect => "parent_defect",
        }
    }
}

/// The reply of the parent to one call. The body of its frame holds the
/// metadata of the reply and then its values.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttemptReplyFrame {
    pub call_id: AttemptCallId,
    kind: ReplyKind,
    meta_len: usize,
    body: Vec<u8>,
}

impl AttemptReplyFrame {
    /// The frame that answers call `call_id` with `reply`.
    pub fn new(call_id: AttemptCallId, reply: &AttemptReply) -> Self {
        match reply {
            AttemptReply::Reply(WireReply::Answered { meta, values }) => Self {
                call_id,
                kind: ReplyKind::Answered,
                meta_len: meta.len(),
                body: joined(meta, values),
            },
            AttemptReply::Reply(WireReply::Refused { meta }) => Self {
                call_id,
                kind: ReplyKind::Refused,
                meta_len: meta.len(),
                body: meta.clone(),
            },
            AttemptReply::ParentDefect => Self {
                call_id,
                kind: ReplyKind::ParentDefect,
                meta_len: 0,
                body: Vec::new(),
            },
        }
    }

    /// The reply of the frame.
    pub fn into_reply(mut self) -> AttemptReply {
        match self.kind {
            ReplyKind::Answered => {
                let values = self.body.split_off(self.meta_len);
                AttemptReply::Reply(WireReply::Answered {
                    meta: self.body,
                    values,
                })
            }
            ReplyKind::Refused => AttemptReply::Reply(WireReply::Refused { meta: self.body }),
            ReplyKind::ParentDefect => AttemptReply::ParentDefect,
        }
    }

    pub(super) fn kind(&self) -> ReplyKind {
        self.kind
    }

    pub(super) fn meta_len(&self) -> usize {
        self.meta_len
    }

    pub(super) fn body(&self) -> &[u8] {
        &self.body
    }
}

/// The two byte strings of a body, one after the other. Pure.
fn joined(first: &[u8], second: &[u8]) -> Vec<u8> {
    let mut body = Vec::with_capacity(first.len() + second.len());
    body.extend_from_slice(first);
    body.extend_from_slice(second);
    body
}

/// The length of the metadata in a body that holds `body_len` bytes.
///
/// Errors: [`MalformedFrame::OutOfBounds`] for `field` when the length is
/// over the bound of a frame or longer than the body.
fn meta_len_in(fields: &Fields<'_>, field: &str, body_len: usize) -> Result<usize, MalformedFrame> {
    let meta_len =
        usize::try_from(fields.whole(field)?).map_err(|_over| fields.out_of_bounds(field))?;
    match meta_len > ATTEMPT_CALL_META_MAXIMUM || meta_len > body_len {
        true => Err(fields.out_of_bounds(field)),
        false => Ok(meta_len),
    }
}

/// Reads the run that a call frame or a `host_seat` frame names: `dispatch` for a run of a shared
/// child, `claim_generation` for the run of an isolated child. The other member
/// of the two is `null`.
pub(super) fn decode_occupant(fields: &Fields<'_>) -> Result<AttemptOccupant, MalformedFrame> {
    let task_id = fields.task_id("task_id")?;
    let dispatch = fields.optional_dispatch("dispatch")?;
    let claim_generation = fields.optional_positive_i64("claim_generation")?;
    match (dispatch, claim_generation) {
        (Some(dispatch), None) => Ok(AttemptOccupant::Shared { dispatch, task_id }),
        (None, Some(claim_generation)) => Ok(AttemptOccupant::Isolated {
            task_id,
            claim_generation,
        }),
        (Some(_), Some(_)) | (None, None) => Err(fields.broken_rule(
            "claim_generation",
            "an isolated run names its claim generation, and a shared run names none",
        )),
    }
}

/// Reads the frame `attempt_call` from its metadata fields and body.
pub(super) fn decode_attempt_call(
    fields: &Fields<'_>,
    body: Vec<u8>,
) -> Result<AttemptCallFrame, MalformedFrame> {
    fields.only(&[
        "kind",
        "call_id",
        "dispatch",
        "task_id",
        "claim_generation",
        "call_meta_bytes",
    ])?;
    let call_id = AttemptCallId::new(fields.whole("call_id")?)
        .ok_or_else(|| fields.out_of_bounds("call_id"))?;
    let occupant = decode_occupant(fields)?;
    let meta_len = meta_len_in(fields, "call_meta_bytes", body.len())?;
    AttemptCallFrame::of_body(call_id, occupant, meta_len, body).map_err(|_refused| {
        fields.broken_rule("call_meta_bytes", "the call metadata is strict JSON")
    })
}

/// Reads the frame `attempt_reply` from its metadata fields and body.
pub(super) fn decode_attempt_reply(
    fields: &Fields<'_>,
    body: Vec<u8>,
) -> Result<AttemptReplyFrame, MalformedFrame> {
    fields.only(&["kind", "call_id", "reply"])?;
    let call_id = AttemptCallId::new(fields.whole("call_id")?)
        .ok_or_else(|| fields.out_of_bounds("call_id"))?;
    let reply = fields.object("reply")?;
    let (kind, meta_len) = match reply.kind()? {
        "answered" => {
            reply.only(&["kind", "meta_bytes"])?;
            (
                ReplyKind::Answered,
                meta_len_in(&reply, "meta_bytes", body.len())?,
            )
        }
        "refused" => {
            reply.only(&["kind", "meta_bytes"])?;
            let meta_len = meta_len_in(&reply, "meta_bytes", body.len())?;
            if meta_len != body.len() {
                return Err(reply.broken_rule("meta_bytes", "a refusal carries no value bytes"));
            }
            (ReplyKind::Refused, meta_len)
        }
        "parent_defect" => {
            reply.only(&["kind"])?;
            super::metadata::no_body("attempt_reply", &body)?;
            (ReplyKind::ParentDefect, 0)
        }
        other => return Err(reply.unknown_kind(other)),
    };
    Ok(AttemptReplyFrame {
        call_id,
        kind,
        meta_len,
        body,
    })
}
