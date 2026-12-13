//! The attempt calls on the wire (v9 `attempt.output.write`,
//! `attempt.publish`, `attempt.read_published`).
//!
//! The attempt operations run as the attempt of an [`AttemptHandle`], never
//! as a call of the app: [`run_attempt_wire`] is the entry that the attempt
//! relay calls. The request of each operation is the operation itself: it
//! needs no registry read and no fact of a client, so the relay builds it
//! with no [`BuildContext`]. The family states the schema of each operation
//! for the codegen and the relay.
//!
//! Steps of an attempt call, in order:
//! 1. the metadata parses (`{"op", "args"}`, at most
//!    [`ATTEMPT_META_MAXIMUM`] bytes); a text that is not JSON, a member that
//!    the shape does not have, or a member that is missing is the defect
//!    `CallShapeRefused` with its path;
//! 2. the operation reads from `args`: a value outside its v9 bound is the
//!    refusal `InvalidCall` with its argument;
//! 3. the operation runs through [`AttemptHandle::run`], so the fence of the
//!    attempt, the fault seam and the allowed refusals apply;
//! 4. the answer writes as JSON plus value bytes, or the refusal writes as
//!    its record.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

mod values;

#[cfg(test)]
mod tests;

use serde_json::Value;

use super::feed_ops::kit::raise_unwritable;
use crate::broker::client_family::ClientFamily;
use crate::client::AttemptHandle;
use crate::operations::attempts::{PublishFromAttempt, ReadPublishedFromAttempt, WriteOutput};
use crate::operations::prepare::refusal_at_prepare;
use crate::operations::wire::operation::{
    built, BuildContext, BuildFuture, ReachedFrom, WireAnswer, WireOperation,
};
use crate::operations::wire::read::{
    ReadFailure, ReadWire, Reader, ShapeCause, ShapeRefused, ValueArea, ValueRefused,
};
use crate::operations::wire::refusal_record::refusal_record;
use crate::operations::wire::run::encode_answer;
use crate::operations::wire::schema::OperationSchema;
use crate::operations::wire::{WireCall, WireReply};
use crate::operations::{CallName, NoWaitOperation};
use crate::refusal::{
    ContractDefect, CoreComponent, DefectCause, DefectSubject, Failure, HorsiesDefect, Refusal,
    RefusalCode, RefusalKind, SubjectTarget, WirePath,
};
use crate::worker::executor::protocol::MAX_META_BYTES;

impl WireOperation for WriteOutput {
    const NAME: &'static str = "write_output";
    const REACHED_FROM: ReachedFrom = ReachedFrom::AppAndAttempt;
    type Request = Self;

    fn build<'a>(request: Self, _context: &'a BuildContext<'a>) -> BuildFuture<'a, Self> {
        built(request)
    }
}

impl WireOperation for PublishFromAttempt {
    const NAME: &'static str = "publish_from_attempt";
    const REACHED_FROM: ReachedFrom = ReachedFrom::AppAndAttempt;
    type Request = Self;

    fn build<'a>(request: Self, _context: &'a BuildContext<'a>) -> BuildFuture<'a, Self> {
        built(request)
    }
}

impl WireOperation for ReadPublishedFromAttempt {
    const NAME: &'static str = "read_published_from_attempt";
    const REACHED_FROM: ReachedFrom = ReachedFrom::AppAndAttempt;
    type Request = Self;

    fn build<'a>(request: Self, _context: &'a BuildContext<'a>) -> BuildFuture<'a, Self> {
        built(request)
    }
}

crate::wire_family!(WriteOutput, PublishFromAttempt, ReadPublishedFromAttempt);

/// The most bytes of the metadata of `schemas`: the widest call. Pure.
const fn widest_meta(schemas: &[OperationSchema]) -> usize {
    let mut widest = 0;
    let mut index = 0;
    while index < schemas.len() {
        let bytes = schemas[index].max_meta_bytes();
        if bytes > widest {
            widest = bytes;
        }
        index += 1;
    }
    widest
}

/// The most bytes of the metadata of a legal attempt call: the widest call of
/// this family, with every text escaped at its worst. The relay frame carries
/// it in its metadata.
pub const ATTEMPT_META_MAXIMUM: usize = widest_meta(SCHEMAS);

const _: () = assert!(
    ATTEMPT_META_MAXIMUM <= MAX_META_BYTES as usize,
    "the metadata of every attempt call fits the metadata of one relay frame"
);

/// Runs one attempt call from its wire form as the attempt of `handle`. The
/// text of the argument of a refusal follows the client family `family`. A
/// refusal is a [`WireReply::Refused`]. A defect panics with a
/// [`HorsiesDefect`] payload.
pub async fn run_attempt_wire(
    call: WireCall,
    handle: &AttemptHandle,
    family: ClientFamily,
) -> WireReply {
    let document = parse_meta(&call.meta);
    let (op, args) = op_and_args(&document);
    let area = ValueArea::new(&call.values);
    let result = match Name::of_text(op) {
        Some(Name::WriteOutput) => run_attempt_one::<WriteOutput>(args, area, handle).await,
        Some(Name::PublishFromAttempt) => {
            run_attempt_one::<PublishFromAttempt>(args, area, handle).await
        }
        Some(Name::ReadPublishedFromAttempt) => {
            run_attempt_one::<ReadPublishedFromAttempt>(args, area, handle).await
        }
        None => raise_shape(None, "meta.op", ShapeCause::VariantUnknown),
    };
    reply_of(result, family)
}

/// Reads the operation `O` from `args` and runs it as the attempt of
/// `handle`.
///
/// Errors: the refusal of the call. A shape failure raises the defect.
async fn run_attempt_one<O>(
    args: &Value,
    area: ValueArea<'_>,
    handle: &AttemptHandle,
) -> Result<WireAnswer, Refusal>
where
    O: WireOperation<Request = O> + NoWaitOperation + ReadWire,
{
    let operation = match O::read(&Reader::root(args, area)) {
        Ok(operation) => operation,
        Err(ReadFailure::Shape(shape)) => raise_shape(Some(O::CALL), &shape.path, shape.cause),
        Err(ReadFailure::Value(refused)) => {
            return Err(value_refusal(O::CALL, &refused, O::REFUSALS))
        }
    };
    let answer = handle.run(operation).await?;
    Ok(encode_answer(&answer))
}

/// The refusal `InvalidCall` of a value outside its bound.
fn value_refusal(call: CallName, refused: &ValueRefused, allowed: &[RefusalCode]) -> Refusal {
    let Some(field) = refused.field else {
        HorsiesDefect {
            subject: DefectSubject::Call(call),
            cause: DefectCause::ContractBroken {
                what: ContractDefect::WireValueRefusedWithoutField,
            },
        }
        .raise()
    };
    refusal_at_prepare(
        call,
        SubjectTarget::NoTarget,
        Failure::refused(
            RefusalKind::InvalidCall {
                code: refused.code,
                field,
            },
            &refused.detail,
        ),
        allowed,
    )
}

/// Raises the defect of metadata that has not the shape of its operation.
fn raise_shape(call: Option<CallName>, path: &str, cause: ShapeCause) -> ! {
    let subject = match call {
        Some(call) => DefectSubject::Call(call),
        None => DefectSubject::Component(CoreComponent::Dispatch),
    };
    HorsiesDefect {
        subject,
        cause: DefectCause::CallShapeRefused {
            path: WirePath::new(&format!("{path} ({})", cause.words())),
        },
    }
    .raise()
}

/// Parses the metadata of an attempt call. A text above
/// [`ATTEMPT_META_MAXIMUM`] bytes or a text that is not JSON raises the
/// defect `CallShapeRefused`.
fn parse_meta(meta: &[u8]) -> Value {
    if meta.len() > ATTEMPT_META_MAXIMUM {
        raise_shape(None, "meta", ShapeCause::CountAboveShape);
    }
    match serde_json::from_slice::<Value>(meta) {
        Ok(document) => document,
        Err(_) => raise_shape(None, "meta", ShapeCause::NotJson),
    }
}

/// The members `op` and `args` of the metadata. A metadata of another shape
/// raises the defect `CallShapeRefused`.
fn op_and_args(document: &Value) -> (&str, &Value) {
    let root = Reader::root(document, ValueArea::new(&[]));
    let read = (|| -> Result<(&str, &Value), ReadFailure> {
        root.only_members(&["op", "args"])?;
        let op = root.member("op")?.text()?;
        let args = root.member("args")?;
        Ok((op, args.json()))
    })();
    match read {
        Ok(pair) => pair,
        Err(ReadFailure::Shape(ShapeRefused { path, cause })) => {
            raise_shape(None, &path.replacen("args", "meta", 1), cause)
        }
        Err(ReadFailure::Value(_)) => raise_shape(None, "meta", ShapeCause::ExpectedText),
    }
}

/// The reply of an attempt call: the answer, or the refusal record.
fn reply_of(result: Result<WireAnswer, Refusal>, family: ClientFamily) -> WireReply {
    match result {
        Ok(answer) => WireReply::Answered {
            meta: serde_json::to_vec(&serde_json::json!({ "answer": answer.json }))
                .unwrap_or_else(|_| raise_unwritable()),
            values: answer.values,
        },
        Err(refusal) => WireReply::Refused {
            meta: serde_json::to_vec(&refusal_record(&refusal, family))
                .unwrap_or_else(|_| raise_unwritable()),
        },
    }
}
