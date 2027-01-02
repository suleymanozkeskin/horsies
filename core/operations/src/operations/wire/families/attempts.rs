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

pub mod app;

pub mod relayed;

use serde_json::Value;

use crate::client_calls::attempt::{AttemptApp, AttemptHandle};
use crate::client_calls::call_form::CallForm;
use crate::client_calls::give_up::CallGiveUp;
use crate::operations::attempts::{PublishFromAttempt, ReadPublishedFromAttempt, WriteOutput};
use crate::operations::call_list::client_operation_of;
use crate::operations::wire::frame_bounds::{
    ATTEMPT_CALL_BODY_MAXIMUM, ATTEMPT_CALL_META_MAXIMUM, MAX_META_BYTES,
};
use crate::operations::wire::operation::{
    built, BuildContext, BuildFuture, ReachedFrom, WireAnswer, WireCallKind, WireOperation,
};
use crate::operations::wire::run::{
    encode_answer, parse_meta, raise_shape, read_request, reply_of, FullCallQueue, OnFullQueue,
    UnsentCause, WireHost, WireRequest,
};
use crate::operations::wire::schema::OperationSchema;
use crate::operations::wire::{WireCall, WireReply};
use crate::operations::NoWaitOperation;
use perennial_core_model::compiled_once::compiled_once;
use perennial_core_model::core::client_family::ClientFamily;
use perennial_core_model::core::defaults::STORED_VALUE_MAXIMUM;
use perennial_core_model::refusal::{Refusal, SubjectTarget};
use perennial_core_model::wire::read::{ReadWire, ShapeCause, ShapeRefused, ValueArea};

impl WireOperation for WriteOutput {
    const NAME: &'static str = "write_output";
    const REACHED_FROM: ReachedFrom = ReachedFrom::AppAndAttempt;
    type Request = Self;
    const KIND: WireCallKind = WireCallKind::Write;

    fn target_of(request: &Self::Request) -> SubjectTarget {
        crate::operations::CoreOperation::target(request)
    }

    fn build<'a>(request: Self, _context: &'a BuildContext<'a>) -> BuildFuture<'a, Self> {
        built(request)
    }
}

impl WireOperation for PublishFromAttempt {
    const NAME: &'static str = "publish_from_attempt";
    const REACHED_FROM: ReachedFrom = ReachedFrom::AppAndAttempt;
    type Request = Self;
    const KIND: WireCallKind = WireCallKind::Write;

    fn target_of(request: &Self::Request) -> SubjectTarget {
        crate::operations::CoreOperation::target(request)
    }

    fn build<'a>(request: Self, _context: &'a BuildContext<'a>) -> BuildFuture<'a, Self> {
        built(request)
    }
}

impl WireOperation for ReadPublishedFromAttempt {
    const NAME: &'static str = "read_published_from_attempt";
    const REACHED_FROM: ReachedFrom = ReachedFrom::AppAndAttempt;
    type Request = Self;
    const KIND: WireCallKind = WireCallKind::Read;

    fn target_of(request: &Self::Request) -> SubjectTarget {
        crate::operations::CoreOperation::target(request)
    }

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
/// [`PerennialDefect`] payload.
#[compiled_once]
pub async fn run_attempt_wire(
    call: WireCall,
    handle: &AttemptHandle,
    family: ClientFamily,
) -> WireReply {
    let meta = parse_meta(&call.meta, ATTEMPT_CALL_META_MAXIMUM);
    let (op, args) = meta.op_and_args();
    let area = ValueArea::new(&call.values);
    let result = match Name::of_text(op) {
        Some(Name::WriteOutput) => run_attempt_one::<WriteOutput>(args, area, handle).await,
        Some(Name::PublishFromAttempt) => {
            run_attempt_one::<PublishFromAttempt>(args, area, handle).await
        }
        Some(Name::ReadPublishedFromAttempt) => {
            run_attempt_one::<ReadPublishedFromAttempt>(args, area, handle).await
        }
        None => run_app_operation(op, args, area, handle).await,
    };
    #[cfg(any(test, feature = "test-support"))]
    crate::operations_test_support::code_sets::refusal_must_be_in_the_model(op, &result);
    reply_of(result, family)
}

const _: () = assert!(
    ATTEMPT_CALL_META_MAXIMUM + STORED_VALUE_MAXIMUM < ATTEMPT_CALL_BODY_MAXIMUM,
    "a call that does not fit a frame has more value bytes than a cluster stores in one value"
);

/// The refusal of the attempt call `call`, which does not fit a relay frame
/// ([`ATTEMPT_CALL_BODY_MAXIMUM`]), in the argument texts of the client family
/// `family`. The worker parent cannot get such a call, so the process of the
/// body answers it, with the refusal of the parent for values that are too
/// large. Reads no database.
///
/// A metadata that is no call of an attempt raises the defect
/// `CallShapeRefused`, as in [`run_attempt_wire`].
pub(crate) fn refuse_large_call(call: &WireCall, family: ClientFamily) -> WireReply {
    refuse_call_without_run(call, family, UnsentCause::ValuesTooLarge)
}

/// What becomes of the attempt call `call` of a client that has the most calls
/// in flight that it may have. A refusal has the argument texts of the client
/// family `family`; nothing is sent to the worker parent, and no database is
/// read.
///
/// A progress write (`attempt.output.write`, `attempt.publish`) always starts:
/// its caller has no refusal for a fault that is not its own, and a dropped
/// write would leave a hole in the output. The body that makes these writes
/// bounds them.
///
/// A metadata that is no call of an attempt raises the defect
/// `CallShapeRefused`, as in [`run_attempt_wire`].
pub fn refuse_attempt_call(
    call: &WireCall,
    family: ClientFamily,
    full: FullCallQueue,
) -> OnFullQueue {
    let meta = parse_meta(&call.meta, ATTEMPT_CALL_META_MAXIMUM);
    match Name::of_text(meta.op_and_args().0) {
        Some(Name::WriteOutput | Name::PublishFromAttempt) => OnFullQueue::Starts,
        Some(Name::ReadPublishedFromAttempt) | None => OnFullQueue::Refused(
            refuse_call_without_run(call, family, UnsentCause::CallQueueFull(full)),
        ),
    }
}

/// The body of [`refuse_large_call`] and [`refuse_attempt_call`].
fn refuse_call_without_run(call: &WireCall, family: ClientFamily, cause: UnsentCause) -> WireReply {
    let meta = parse_meta(&call.meta, ATTEMPT_CALL_META_MAXIMUM);
    let (op, args) = meta.op_and_args();
    let refusal = match (Name::of_text(op), client_operation_of(op)) {
        (Some(name), _) => refuse_without_run(name, args, &call.values, cause),
        (None, Some(operation)) => operation.refuse_without_run(args, &call.values, cause),
        (None, None) => raise_shape(
            None,
            &ShapeRefused {
                path: "meta.op".to_owned(),
                cause: ShapeCause::VariantUnknown,
            },
        ),
    };
    reply_of(Err(refusal), family)
}

/// Runs the operation of the wire name `op` that `attempt.app` offers (a send,
/// a start, a state read, a command) as the attempt of `handle`. It builds
/// from the facts of the client that serves the worker, and runs with the
/// fence of the attempt as its origin.
///
/// Errors: the refusal of the call. A name that no operation of
/// `attempt.app` has (an operation that waits, or an unknown one), and a call
/// of an attempt that no client serves, raise the defect `CallShapeRefused`.
async fn run_app_operation(
    op: &str,
    args: &Value,
    area: ValueArea<'_>,
    handle: &AttemptHandle,
) -> Result<WireAnswer, Refusal> {
    let unknown = ShapeRefused {
        path: "meta.op".to_owned(),
        cause: ShapeCause::VariantUnknown,
    };
    let AttemptApp::OfClient(facts) = handle.here().app else {
        raise_shape(None, &unknown)
    };
    let Some(operation) = client_operation_of(op) else {
        raise_shape(None, &unknown)
    };
    let request = WireRequest {
        host: WireHost::Attempt { handle, facts },
        args,
        area,
        form: CallForm::Async,
        give_up: CallGiveUp::AppDefault,
    };
    operation.run(request).await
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
    let operation: O = read_request(O::CALL, SubjectTarget::NoTarget, args, area, O::REFUSALS)?;
    let answer = handle.run_here(operation).await?;
    Ok(encode_answer(&answer))
}
