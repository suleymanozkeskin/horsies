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

use crate::durable::recorded_calls::RecordedSignalOrStart;
use crate::durable::wire_context::answers::{RecordBegunWire, StatementOutcomeWire};
use crate::durable::wire_context::calls::{
    read_context_call, CallUnread, ContextCallSchema, WireContextCall,
};
use crate::durable::wire_context::failures::{BodyResultWire, UnansweredReply};
use crate::durable::wire_context::members::NameText;
use crate::durable::wire_context::request_members::CallInputWire;
use crate::durable::wire_context::resolve::{
    prepare_answer, resolve_retention_wire, resolve_wire_call, PreparedAnswer,
};
use crate::durable::wire_context::scalars::{SlotNumber, Small, Unsigned32};
use crate::durable::wire_context::CONTEXT_WIRE_META_MAXIMUM;
use crate::durable::{InvalidDurableCall, RecordBegun};
use crate::host::context_calls::execute;
use crate::host::context_handle::CallError;
use crate::host::{
    ContextAnswer, ContextCall, ContextCallName, ContextReply, DurableContextHandle,
};
use perennial_core_model::own_frame::EntryFuture;
use perennial_core_model::refusal::{
    ContractDefect, CoreComponent, DefectCause, DefectSubject, PerennialDefect, WirePath,
};
use perennial_core_model::wire::read::{ReadWire, Reader, ShapeCause, ShapeRefused, ValueArea};
use perennial_core_model::wire::shape::WireShape;
use perennial_core_model::wire::write::{WireOut, WriteWire};
use perennial_core_operations::operations::wire::families::sends::values::RetentionWire;
use perennial_core_operations::operations::wire::operation::WireAnswer;
use perennial_core_operations::operations::wire::run::encode_answer;
use perennial_core_operations::operations::wire::{WireCall, WireReply};

/// The path of the whole metadata in a shape failure.
const META_PATH: &str = "meta";

context_record! {
    /// The members of `new_segment`: the plain carry of the next segment, the
    /// workflow that it continues (the workflow of the run) and the version
    /// that it runs on (`null`: the run's own version).
    pub struct NewSegmentCall {
        carry: CallInputWire,
        target_workflow: NameText,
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
    /// Runs one context call whose retention classes and published value names
    /// are given by name, resolving them through the durable registry cache
    /// before executing the call.
    pub async fn dispatch_named(&self, call: WireContextCall) -> ContextReply {
        if let WireContextCall::Direct(ContextCall::StepStatement { tx, statement }) = call {
            return ContextReply::Answer(ContextAnswer::StepStatement(
                self.services().open_step.run_statement(tx, statement).await,
            ));
        }
        let services = self.services();
        match self
            .run_call(call.name(), move |context| {
                Box::pin(async move {
                    let typed = resolve_wire_call(context, call).await?;
                    execute(context, typed, services).await
                })
            })
            .await
        {
            Ok(answer) => ContextReply::Answer(answer),
            Err(error) => reply_of_call_error(error),
        }
    }

    /// Runs `signal_or_start` whose retention classes are given by name (or
    /// omitted to use the registered version's class), returning both the
    /// recorded answer and the receiver's resolved [`RetentionWire`] when a run
    /// was started or signalled.
    pub async fn dispatch_signal_or_start_named(
        &self,
        call: super::requests::SignalOrStartCall,
    ) -> Result<(RecordedSignalOrStart, Option<RetentionWire>), ContextReply> {
        let services = self.services();
        match self
            .run_call(ContextCallName::SignalOrStart, move |context| {
                Box::pin(async move {
                    let typed =
                        resolve_wire_call(context, WireContextCall::SignalOrStart(call)).await?;
                    let answer = execute(context, typed, services).await?;
                    let ContextAnswer::SignalOrStarted(recorded) = answer else {
                        unreachable!("signal_or_start answered {answer:?}");
                    };
                    let receiver_retention = match &recorded {
                        RecordedSignalOrStart::StartedWithSignal { sent, .. }
                        | RecordedSignalOrStart::SignaledOpenRun { sent, .. } => Some(
                            resolve_retention_wire(context, sent.receiver.retention_class_id)
                                .await?,
                        ),
                        RecordedSignalOrStart::Refused(_) => None,
                    };
                    Ok((recorded, receiver_retention))
                })
            })
            .await
        {
            Ok(pair) => Ok(pair),
            Err(error) => Err(reply_of_call_error(error)),
        }
    }

    /// Runs one context call from its wire form: `{"call": "<name>",
    /// ...members}` in the metadata and the value slots in the value area. It
    /// runs through [`Self::dispatch_wire`], so its journal is the journal of
    /// the typed methods.
    ///
    /// An answered call is [`WireReply::Answered`] (`{"answer": ...}` and the
    /// value bytes of the answer); every other reply is [`WireReply::Refused`]
    /// with its record (`{"reply": ...}`). A metadata that does not have the
    /// shape of its call answers the defect `CallShapeRefused` with its path.
    pub fn dispatch_wire_bytes(&self, call: WireCall) -> EntryFuture<'_, WireReply> {
        Box::pin(self.reply_of_context_call(call))
    }

    /// The body of [`Self::dispatch_wire_bytes`].
    async fn reply_of_context_call(&self, call: WireCall) -> WireReply {
        let wire_call = match read_call(self, &call) {
            Ok(wire_call) => wire_call,
            Err(unread) => return unanswered_reply(self.reply_of_unread(unread)),
        };
        if let WireContextCall::Direct(ContextCall::StepStatement { tx, statement }) = wire_call {
            let outcome = self.services().open_step.run_statement(tx, statement).await;
            return answered(encode_answer(&StatementOutcomeWire::from(outcome)));
        }
        let services = self.services();
        let outcome = self
            .run_call(wire_call.name(), move |context| {
                Box::pin(async move {
                    let typed = resolve_wire_call(context, wire_call).await?;
                    let answer = execute(context, typed, services).await?;
                    prepare_answer(context, answer).await
                })
            })
            .await;
        match outcome {
            Ok(PreparedAnswer::Encoded(wire)) => answered(wire),
            Ok(PreparedAnswer::RecordBegun(begun)) => {
                answered(encode_answer(&record_begun(self, begun)))
            }
            Err(error) => unanswered_reply(reply_of_call_error(error)),
        }
    }

    /// The steps that the segment can still record, in wire form
    /// (`{"answer": n}`). Synchronous: no I/O and no codec.
    pub fn segment_steps_left_wire(&self) -> WireReply {
        match self.segment_steps_left() {
            Ok(left) => answered(encode_answer(&Unsigned32(left))),
            Err(error) => unanswered_reply(ContextReply::of_body_error(error)),
        }
    }

    /// Ends the segment with the carry of `call` (the record
    /// [`NewSegmentCall`]), in wire form: the answer is the body result that
    /// the host returns at the end of its body. Synchronous: no I/O and no
    /// codec.
    pub fn new_segment_wire(&self, call: &WireCall) -> WireReply {
        let request = match read_new_segment(call) {
            Ok(request) => request,
            Err(unread) => return unanswered_reply(self.reply_of_unread(unread)),
        };
        let target_version = request.target_version.map(|version| version.0);
        match self.new_segment_of(&request.target_workflow.0, request.carry, target_version) {
            Ok(result) => answered(encode_answer(&BodyResultWire::from(result))),
            Err(error) => unanswered_reply(ContextReply::of_body_error(error)),
        }
    }

    /// The reply of a call that did not read: the defect of the client library,
    /// or the refusal of the argument.
    fn reply_of_unread(&self, unread: CallUnread) -> ContextReply {
        match unread_call_of(unread) {
            UnreadCall::Defect(defect) => ContextReply::Defect(defect),
            UnreadCall::Refused { call, cause } => {
                reply_of_call_error(self.refuse_call(call, cause))
            }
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

/// Reads the wire call of `call`.
fn read_call(
    handle: &DurableContextHandle,
    call: &WireCall,
) -> Result<WireContextCall, CallUnread> {
    let document = parse_meta(&call.meta)?;
    let root = Reader::root(&document, ValueArea::new(&call.values));
    read_context_call(&root, handle)
}

/// Reads the members of `new_segment`.
fn read_new_segment(call: &WireCall) -> Result<NewSegmentCall, CallUnread> {
    let document = parse_meta(&call.meta)?;
    let root = Reader::root(&document, ValueArea::new(&call.values));
    NewSegmentCall::read(&root)
        .map_err(|failure| CallUnread::in_call(ContextCallName::NewSegment, failure))
}

/// The path or the text `text` of a reader, with the root named `meta`. Pure.
fn meta_path(text: &str) -> String {
    match text.strip_prefix("args") {
        Some(rest) => format!("{META_PATH}{rest}"),
        None => text.to_owned(),
    }
}

/// The defect of a metadata that does not have the shape of its call.
fn shape_defect(path_and_cause: &str) -> PerennialDefect {
    PerennialDefect {
        subject: DefectSubject::Component(CoreComponent::DurableContext),
        cause: DefectCause::CallShapeRefused {
            path: WirePath::new(path_and_cause),
        },
    }
}

/// What a call that did not read is.
#[derive(Debug)]
enum UnreadCall {
    /// A defect of the client library.
    Defect(PerennialDefect),
    /// The refusal of an argument of `call`.
    Refused {
        call: ContextCallName,
        cause: InvalidDurableCall,
    },
}

/// What a call that did not read is, with the paths of the metadata. Pure.
fn unread_call_of(unread: CallUnread) -> UnreadCall {
    match unread {
        CallUnread::Shape(shape) => UnreadCall::Defect(shape_defect(&format!(
            "{} ({})",
            meta_path(&shape.path),
            shape.cause.words()
        ))),
        CallUnread::Value { call, refused } => match refused.field {
            Some(field) => UnreadCall::Refused {
                call,
                cause: InvalidDurableCall::WireValueRefused {
                    code: refused.code,
                    field,
                    detail: meta_path(&refused.detail),
                },
            },
            None => UnreadCall::Defect(PerennialDefect {
                subject: DefectSubject::Component(CoreComponent::DurableContext),
                cause: DefectCause::ContractBroken {
                    what: ContractDefect::WireValueRefusedWithoutField,
                },
            }),
        },
        CallUnread::RecordSlotNotHeld { number } => UnreadCall::Defect(shape_defect(&format!(
            "{META_PATH}.slot (no record begin of this body holds the slot {number})"
        ))),
    }
}

/// The reply of a call error from `run_call`. Pure.
fn reply_of_call_error(error: CallError) -> ContextReply {
    match error {
        CallError::AnotherCallRuns => {
            ContextReply::Defect(crate::host::CallWhileAnotherRuns.defect())
        }
        CallError::ClientClosed => ContextReply::Defect(PerennialDefect {
            subject: DefectSubject::Component(CoreComponent::DurableContext),
            cause: DefectCause::ClientClosedDuringCall,
        }),
        CallError::Body(error) => ContextReply::of_body_error(error),
    }
}

/// The wire form of an unanswered `reply` (suspend, stop, failure, or defect).
fn unanswered_reply(reply: ContextReply) -> WireReply {
    match reply {
        ContextReply::Suspended => unanswered(&UnansweredReply::Suspended {}),
        ContextReply::Stopped => unanswered(&UnansweredReply::Stopped {}),
        ContextReply::Failed(error) => unanswered(&UnansweredReply::Failed {
            error: error.into(),
        }),
        ContextReply::Defect(defect) => unanswered(&UnansweredReply::of_defect(&defect)),
        ContextReply::Answer(_) => raise_unwritable(),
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
    PerennialDefect {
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
            CallUnread::Value { .. } | CallUnread::RecordSlotNotHeld { .. } => {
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
    use perennial_core_model::catalog::InvalidCallCode;
    use perennial_core_model::refusal::CallField;
    use perennial_core_model::wire::read::ValueRefused;

    fn refused(field: Option<CallField>) -> CallUnread {
        CallUnread::Value {
            call: ContextCallName::Sleep,
            refused: ValueRefused {
                code: InvalidCallCode::CountOutOfRange,
                field,
                item: None,
                detail: "args.until: 0 is outside 1..=9".to_owned(),
            },
        }
    }

    #[test]
    fn a_value_refused_at_a_named_argument_fails_the_call_with_that_argument() {
        match unread_call_of(refused(Some(CallField::Until))) {
            UnreadCall::Refused { call, cause } => {
                let argument = cause.coded_argument();
                assert_eq!(call, ContextCallName::Sleep);
                assert_eq!(argument.code, InvalidCallCode::CountOutOfRange);
                assert_eq!(argument.field, CallField::Until);
            }
            UnreadCall::Defect(defect) => {
                panic!("the call fails as an invalid call: {defect:?}")
            }
        }
    }

    #[test]
    fn a_value_refused_at_no_argument_is_a_defect_of_the_client_library() {
        match unread_call_of(refused(None)) {
            UnreadCall::Defect(defect) => assert_eq!(
                defect.cause,
                DefectCause::ContractBroken {
                    what: ContractDefect::WireValueRefusedWithoutField,
                }
            ),
            UnreadCall::Refused { cause, .. } => {
                panic!("a refusal with no argument is a defect: {cause:?}")
            }
        }
    }
}
