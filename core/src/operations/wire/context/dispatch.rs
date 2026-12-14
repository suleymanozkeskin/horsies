//! The wire entries of the durable context: one asynchronous entry for the
//! context calls, and the two synchronous reads.
//!
//! Steps of a call:
//! 1. the metadata parses and reads into the typed [`ContextCall`]: a shape
//!    failure is the defect `CallShapeRefused` with its path; a value outside
//!    the bound of its wire type is the failure `InvalidCall`, as the typed
//!    methods answer a value outside its bound;
//! 2. the call runs through [`DurableContextHandle::dispatch_wire`], the path
//!    of the typed methods;
//! 3. the reply writes: an answer as `{"answer": ...}` with its value bytes,
//!    any other reply as its record (`{"reply": ...}`).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use serde_json::{json, Value};

use crate::host::{ContextAnswer, ContextCall, ContextReply, DurableContextHandle};
use crate::operations::wire::context::answers::{
    PublishOutcomeWire, RecordBegunWire, RecordedReplyWire, RecordedSendWire,
    RecordedSignalOrStartWire, RecordedSignalWire, RecordedStartWire, StatementOutcomeWire,
};
use crate::operations::wire::context::calls::{read_context_call, CallUnread, ContextCallSchema};
use crate::operations::wire::context::failures::{BodyResultWire, UnansweredReply};
use crate::operations::wire::context::members::{HandleWire, StepOutcomeWire};
use crate::operations::wire::context::scalars::{NoMembers, SlotNumber, Small, Unsigned32};
use crate::operations::wire::context::wait_answers::{
    RecordedCancelWire, RecordedCommandWire, RecordedEndRequestWire, RecordedReadWire,
    WaitAllAnswerWire, WaitFirstAnswerWire,
};
use crate::operations::wire::context::CONTEXT_WIRE_META_MAXIMUM;
use crate::operations::wire::operation::WireAnswer;
use crate::operations::wire::read::{ReadWire, Reader, ShapeCause, ShapeRefused, ValueArea};
use crate::operations::wire::run::encode_answer;
use crate::operations::wire::scalars::UserJson;
use crate::operations::wire::shape::WireShape;
use crate::operations::wire::write::{WireOut, WriteWire};
use crate::operations::wire::{WireCall, WireReply};
use crate::refusal::{
    ContractDefect, CoreComponent, DefectCause, DefectSubject, HorsiesDefect, WirePath,
};
use crate::workflow_engine::durable::{DurableBodyError, InvalidDurableCall, RecordBegun};

/// The path of the whole metadata in a shape failure.
const META_PATH: &str = "meta";

context_record! {
    /// The members of `new_segment`: the plain carry of the next segment and
    /// the version that it runs on (`null`: the run's own version).
    pub struct NewSegmentCall {
        carry: UserJson,
        target_version: Option<Small>,
    }
}

/// The schema of the synchronous read `segment_steps_left`: no metadata, the
/// count of the steps that the segment can still record.
pub const SEGMENT_STEPS_LEFT_SCHEMA: ContextCallSchema = ContextCallSchema {
    name: "segment_steps_left",
    members: &[],
    answer: Unsigned32::SHAPE,
};

/// The schema of the synchronous `new_segment`: the metadata is the record of
/// its members (no `call` member), the answer the body result to return.
pub const NEW_SEGMENT_SCHEMA: ContextCallSchema = ContextCallSchema {
    name: "new_segment",
    members: NewSegmentCall::FIELDS,
    answer: BodyResultWire::SHAPE,
};

impl DurableContextHandle {
    /// Runs one context call from its wire form: `{"call": "<name>",
    /// ...members}` in the metadata and the value slots in the value area. It
    /// runs through [`Self::dispatch_wire`], so its journal is the journal of
    /// the typed methods.
    ///
    /// An answered call is [`WireReply::Answered`] (`{"answer": ...}` and the
    /// value bytes of the answer); every other reply is [`WireReply::Refused`]
    /// with its record (`{"reply": ...}`). A metadata that does not have the
    /// shape of its call answers the defect `CallShapeRefused` with its path.
    pub async fn dispatch_wire_bytes(&self, call: WireCall) -> WireReply {
        let reply = match read_call(self, &call) {
            Ok(context_call) => self.dispatch_wire(context_call).await,
            Err(unread) => reply_of_unread(unread),
        };
        reply_wire(self, reply)
    }

    /// The steps that the segment can still record, in wire form
    /// (`{"answer": n}`). Synchronous: no I/O and no codec.
    pub fn segment_steps_left_wire(&self) -> WireReply {
        match self.segment_steps_left() {
            Ok(left) => answered(encode_answer(&Unsigned32(left))),
            Err(error) => reply_wire(self, ContextReply::of_body_error(error)),
        }
    }

    /// Ends the segment with the carry of `call` (the record
    /// [`NewSegmentCall`]), in wire form: the answer is the body result that
    /// the host returns at the end of its body. Synchronous: no I/O and no
    /// codec.
    pub fn new_segment_wire(&self, call: &WireCall) -> WireReply {
        let request = match read_new_segment(call) {
            Ok(request) => request,
            Err(unread) => return reply_wire(self, reply_of_unread(unread)),
        };
        let carry = request.carry.0;
        let target_version = request.target_version.map(|version| version.0);
        match self.new_segment(carry, target_version) {
            Ok(result) => answered(encode_answer(&BodyResultWire::from(result))),
            Err(error) => reply_wire(self, ContextReply::of_body_error(error)),
        }
    }
}

/// Parses the metadata of a call.
///
/// Errors: a shape failure when the metadata passes
/// [`CONTEXT_WIRE_META_MAXIMUM`] or is not JSON.
fn parse_meta(meta: &[u8]) -> Result<Value, CallUnread> {
    let refused = |cause| {
        CallUnread::Shape(ShapeRefused {
            path: META_PATH.to_owned(),
            cause,
        })
    };
    match meta.len() > CONTEXT_WIRE_META_MAXIMUM {
        true => Err(refused(ShapeCause::CountAboveShape)),
        false => serde_json::from_slice(meta).map_err(|_| refused(ShapeCause::NotJson)),
    }
}

/// Reads the typed call of `call`.
fn read_call(handle: &DurableContextHandle, call: &WireCall) -> Result<ContextCall, CallUnread> {
    let document = parse_meta(&call.meta)?;
    let root = Reader::root(&document, ValueArea::new(&call.values));
    read_context_call(&root, handle)
}

/// Reads the members of `new_segment`.
fn read_new_segment(call: &WireCall) -> Result<NewSegmentCall, CallUnread> {
    let document = parse_meta(&call.meta)?;
    let root = Reader::root(&document, ValueArea::new(&call.values));
    NewSegmentCall::read(&root).map_err(CallUnread::from)
}

/// The path or the text `text` of a reader, with the root named `meta`. Pure.
fn meta_path(text: &str) -> String {
    match text.strip_prefix("args") {
        Some(rest) => format!("{META_PATH}{rest}"),
        None => text.to_owned(),
    }
}

/// The defect of a metadata that does not have the shape of its call.
fn shape_defect(path_and_cause: &str) -> HorsiesDefect {
    HorsiesDefect {
        subject: DefectSubject::Component(CoreComponent::DurableContext),
        cause: DefectCause::CallShapeRefused {
            path: WirePath::new(path_and_cause),
        },
    }
}

/// The reply of a call that did not read. Pure.
fn reply_of_unread(unread: CallUnread) -> ContextReply {
    match unread {
        CallUnread::Shape(shape) => ContextReply::Defect(shape_defect(&format!(
            "{} ({})",
            meta_path(&shape.path),
            shape.cause.words()
        ))),
        CallUnread::Value(refused) => match refused.field {
            Some(field) => ContextReply::Failed(DurableBodyError::InvalidCall(
                InvalidDurableCall::WireValueRefused {
                    code: refused.code,
                    field,
                    detail: meta_path(&refused.detail),
                },
            )),
            None => ContextReply::Defect(HorsiesDefect {
                subject: DefectSubject::Component(CoreComponent::DurableContext),
                cause: DefectCause::ContractBroken {
                    what: ContractDefect::WireValueRefusedWithoutField,
                },
            }),
        },
        CallUnread::RecordSlotNotHeld { number } => ContextReply::Defect(shape_defect(&format!(
            "{META_PATH}.slot (no record begin of this body holds the slot {number})"
        ))),
    }
}

/// The wire form of `reply`.
fn reply_wire(handle: &DurableContextHandle, reply: ContextReply) -> WireReply {
    match reply {
        ContextReply::Answer(answer) => answered(written_answer(handle, answer)),
        ContextReply::Suspended => unanswered(&UnansweredReply::Suspended {}),
        ContextReply::Stopped => unanswered(&UnansweredReply::Stopped {}),
        ContextReply::Failed(error) => unanswered(&UnansweredReply::Failed {
            error: error.into(),
        }),
        ContextReply::Defect(defect) => unanswered(&UnansweredReply::of_defect(&defect)),
    }
}

/// The answer of a record begin: a new step holds its slot in the handle and
/// gives the host the number of the slot.
fn record_begun(handle: &DurableContextHandle, begun: RecordBegun) -> RecordBegunWire {
    match begun {
        RecordBegun::Recorded(outcome) => RecordBegunWire::Recorded {
            outcome: outcome.into(),
        },
        RecordBegun::ComputeNow(slot) => RecordBegunWire::ComputeNow {
            slot: SlotNumber(handle.hold_record_slot(slot)),
        },
    }
}

/// The answer JSON and value bytes of `answer`.
fn written_answer(handle: &DurableContextHandle, answer: ContextAnswer) -> WireAnswer {
    match answer {
        ContextAnswer::Done => encode_answer(&NoMembers),
        ContextAnswer::StepOutcome(outcome) => encode_answer(&StepOutcomeWire::from(outcome)),
        ContextAnswer::Handle(step) => encode_answer(&HandleWire::from(step)),
        ContextAnswer::StepStatement(outcome) => {
            encode_answer(&StatementOutcomeWire::from(outcome))
        }
        ContextAnswer::Bool(flag) => encode_answer(&flag),
        ContextAnswer::Time(at) => encode_answer(&at),
        ContextAnswer::Id(id) => encode_answer(&id),
        ContextAnswer::RecordBegun(begun) => encode_answer(&record_begun(handle, begun)),
        ContextAnswer::Publish(outcome) => encode_answer(&PublishOutcomeWire::from(outcome)),
        ContextAnswer::Sent(sent) => encode_answer(&RecordedSendWire::from(sent)),
        ContextAnswer::Started(started) => encode_answer(&RecordedStartWire::from(started)),
        ContextAnswer::Signalled(signal) => encode_answer(&RecordedSignalWire::from(signal)),
        ContextAnswer::SignalOrStarted(answer) => {
            encode_answer(&RecordedSignalOrStartWire::from(answer))
        }
        ContextAnswer::Replied(reply) => encode_answer(&RecordedReplyWire::from(reply)),
        ContextAnswer::EndRequested(request) => {
            encode_answer(&RecordedEndRequestWire::from(request))
        }
        ContextAnswer::Commanded(command) => encode_answer(&RecordedCommandWire::from(command)),
        ContextAnswer::TaskCancelled(cancel) => encode_answer(&RecordedCancelWire::from(cancel)),
        ContextAnswer::Read(read) => encode_answer(&RecordedReadWire::from(read)),
        ContextAnswer::WaitFirst(answer) => encode_answer(&WaitFirstAnswerWire::from(answer)),
        ContextAnswer::WaitAll(answer) => encode_answer(&WaitAllAnswerWire::from(answer)),
    }
}

/// The reply of an answered call.
fn answered(answer: WireAnswer) -> WireReply {
    WireReply::Answered {
        meta: json_bytes(&json!({ "answer": answer.json })),
        values: answer.values,
    }
}

/// The reply of a call that did not answer: its record, with no value area.
fn unanswered(record: &UnansweredReply) -> WireReply {
    WireReply::Refused {
        meta: json_bytes(&record.write(&mut WireOut::new())),
    }
}

/// The bytes of the JSON `value`.
fn json_bytes(value: &Value) -> Vec<u8> {
    serde_json::to_vec(value).unwrap_or_else(|_| raise_unwritable())
}

/// Raises the defect of a reply that does not write as JSON. A JSON value of
/// the core always writes; this is a broken invariant.
fn raise_unwritable() -> ! {
    HorsiesDefect {
        subject: DefectSubject::Component(CoreComponent::DurableContext),
        cause: DefectCause::ContractBroken {
            what: ContractDefect::WireAnswerNotWritable,
        },
    }
    .raise()
}

#[cfg(test)]
mod meta_bound_tests {
    use super::*;

    fn shape_of(unread: CallUnread) -> ShapeRefused {
        match unread {
            CallUnread::Shape(shape) => shape,
            CallUnread::Value(_) | CallUnread::RecordSlotNotHeld { .. } => {
                panic!("a metadata that cannot parse is a shape failure")
            }
        }
    }

    #[test]
    fn metadata_above_the_bound_is_refused_by_its_size_before_it_is_parsed() {
        let refused = parse_meta(&vec![b' '; CONTEXT_WIRE_META_MAXIMUM + 1])
            .map(drop)
            .expect_err("the metadata is above the bound");
        let shape = shape_of(refused);
        assert_eq!(shape.path, META_PATH);
        assert_eq!(shape.cause, ShapeCause::CountAboveShape);
    }

    #[test]
    fn metadata_at_the_bound_is_parsed_and_one_that_is_not_json_is_refused_as_such() {
        let mut at_the_bound = b"{}".to_vec();
        at_the_bound.resize(CONTEXT_WIRE_META_MAXIMUM, b' ');
        assert_eq!(parse_meta(&at_the_bound).ok(), Some(json!({})));
        let shape = shape_of(parse_meta(b"{").map(drop).expect_err("not JSON"));
        assert_eq!(shape.cause, ShapeCause::NotJson);
    }
}

#[cfg(test)]
mod refused_value_tests {
    use super::*;
    use crate::catalog::InvalidCallCode;
    use crate::operations::wire::read::ValueRefused;
    use crate::refusal::CallField;

    fn refused(field: Option<CallField>) -> CallUnread {
        CallUnread::Value(ValueRefused {
            code: InvalidCallCode::CountOutOfRange,
            field,
            detail: "args.until: 0 is outside 1..=9".to_owned(),
        })
    }

    #[test]
    fn a_value_refused_at_a_named_argument_fails_the_call_with_that_argument() {
        match reply_of_unread(refused(Some(CallField::Until))) {
            ContextReply::Failed(DurableBodyError::InvalidCall(cause)) => {
                let argument = cause.coded_argument();
                assert_eq!(argument.code, InvalidCallCode::CountOutOfRange);
                assert_eq!(argument.field, CallField::Until);
            }
            other @ (ContextReply::Answer(_)
            | ContextReply::Suspended
            | ContextReply::Stopped
            | ContextReply::Failed(_)
            | ContextReply::Defect(_)) => panic!("the call fails as an invalid call: {other:?}"),
        }
    }

    #[test]
    fn a_value_refused_at_no_argument_is_a_defect_of_the_client_library() {
        match reply_of_unread(refused(None)) {
            ContextReply::Defect(defect) => assert_eq!(
                defect.cause,
                DefectCause::ContractBroken {
                    what: ContractDefect::WireValueRefusedWithoutField,
                }
            ),
            other @ (ContextReply::Answer(_)
            | ContextReply::Suspended
            | ContextReply::Stopped
            | ContextReply::Failed(_)) => {
                panic!("a refusal with no argument is a defect: {other:?}")
            }
        }
    }
}
