//! The closed set of the context calls on the wire: one entry for each
//! variant of [`ContextCall`], with its wire name, its members, the shape of
//! its answer and its conversion into the typed call.
//!
//! The metadata of a call is `{"call": "<name>", ...members}`. The table
//! states each call once: the reader, the published schema and the derived
//! metadata bound follow from it.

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

use crate::host::{ContextCall, DurableContextHandle};
use crate::operations::wire::context::answers::{
    PublishOutcomeWire, RecordBegunWire, RecordedReplyWire, RecordedSendWire,
    RecordedSignalOrStartWire, RecordedSignalWire, RecordedStartWire, StatementOutcomeWire,
};
use crate::operations::wire::context::members::{HandleWire, StepOutcomeWire};
use crate::operations::wire::context::requests::{
    AwaitStepCall, CancelTaskCall, ChildCall, CommandCall, DatabaseStepCallWire, EmptyCall,
    InlineStepCallWire, PatchAppliesCall, PublishCall, ReadOtherRunCall, RecordFinishCall,
    ReplyCall, RequestEndCall, SendCall, SignalCall, SignalOrStartCall, SleepCall, StartCall,
    StepStatementCall, StopStepsCall, TaskStepCall, WaitAllCall, WaitFirstCall,
};
use crate::operations::wire::context::scalars::{NoMembers, ReadArguments};
use crate::operations::wire::context::wait_answers::{
    RecordedCancelWire, RecordedCommandWire, RecordedEndRequestWire, RecordedReadWire,
    WaitAllAnswerWire, WaitFirstAnswerWire,
};
use crate::operations::wire::read::{ReadFailure, Reader, ShapeCause, ShapeRefused, ValueRefused};
use crate::operations::wire::shape::{WireField, WireShape, WireType, WireVariant};

/// The member of the metadata that names the call.
pub const CALL_TAG: &str = "call";

/// The schema of one context call: what the Python and TypeScript codegen
/// reads to make the encoder of the call and the decoder of its answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ContextCallSchema {
    /// The `call` member of the metadata.
    pub name: &'static str,
    /// The members of the call, after `call`.
    pub members: &'static [WireField],
    /// The `answer` member of an answered call.
    pub answer: WireType,
}

/// Why the metadata of a call did not read into a typed call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CallUnread {
    /// The metadata is not what a generated encoder writes: a defect of the
    /// client library.
    Shape(ShapeRefused),
    /// A value outside the bound of its wire type: the call answers it as an
    /// invalid call, as the typed methods answer a value outside its bound.
    Value(ValueRefused),
    /// A `record_finish` names a slot that no `record_begin` of the body
    /// holds: a defect of the client library.
    RecordSlotNotHeld { number: u64 },
}

impl From<ReadFailure> for CallUnread {
    fn from(failure: ReadFailure) -> Self {
        match failure {
            ReadFailure::Shape(shape) => Self::Shape(shape),
            ReadFailure::Value(value) => Self::Value(value),
        }
    }
}

/// Refuses a member of the call at `from` that is neither `call` nor one of
/// `names`.
fn only_call_members(from: &Reader<'_>, names: &[&str]) -> Result<(), ReadFailure> {
    for key in from.object()?.keys() {
        if key != CALL_TAG && !names.contains(&key.as_str()) {
            return Err(from.member(key)?.shape(ShapeCause::MemberUnknown));
        }
    }
    Ok(())
}

/// A parsed context call from the wire: either already converted into a typed
/// [`ContextCall`], or carrying named retention classes / published value
/// names that the durable context resolves through its registry cache before
/// executing.
#[derive(Debug)]
pub enum WireContextCall {
    Direct(ContextCall),
    Send(SendCall),
    Start(StartCall),
    Signal(SignalCall),
    SignalOrStart(SignalOrStartCall),
    RequestEnd(RequestEndCall),
    CommandWorkflowRun(CommandCall),
    CancelTaskRun(CancelTaskCall),
    ReadOtherRun(ReadOtherRunCall),
    WaitFirst(WaitFirstCall),
    WaitAll(WaitAllCall),
}

/// The conversion of the members of a call into the parsed wire call. It may
/// read the handle (a held record slot).
type IntoCall<R> = fn(R, &DurableContextHandle) -> Result<WireContextCall, CallUnread>;

/// The table of the context calls.
macro_rules! context_calls {
    ( $( $text:literal => $record:ty, answer $answer:ty, $convert:expr; )+ ) => {
        /// The schema of every context call, in the order of the table.
        pub const CONTEXT_CALL_SCHEMAS: &[ContextCallSchema] = &[
            $( ContextCallSchema {
                name: $text,
                members: <$record>::FIELDS,
                answer: <$answer as WireShape>::SHAPE,
            }, )+
        ];

        /// The shape of the metadata of every context call: a tagged union
        /// whose tag is `call`.
        pub const CONTEXT_CALL_SHAPE: WireType = WireType::Tagged {
            tag: CALL_TAG,
            variants: &[ $( WireVariant { tag: $text, fields: <$record>::FIELDS }, )+ ],
        };

        /// Reads the call that `name` names from the members at `from`.
        fn read_named_call(
            name: &Reader<'_>,
            from: &Reader<'_>,
            handle: &DurableContextHandle,
        ) -> Result<WireContextCall, CallUnread> {
            match name.text()? {
                $( $text => {
                    only_call_members(from, <$record>::NAMES)?;
                    let record = <$record as ReadArguments>::read_arguments(from)?;
                    let convert: IntoCall<$record> = $convert;
                    convert(record, handle)
                } )+
                _ => Err(CallUnread::Shape(ShapeRefused {
                    path: name.path().to_owned(),
                    cause: ShapeCause::VariantUnknown,
                })),
            }
        }
    };
}

context_calls! {
    "run_step" => TaskStepCall, answer StepOutcomeWire,
        |call, _| Ok(WireContextCall::Direct(ContextCall::RunStep(call.into())));
    "start_step" => TaskStepCall, answer HandleWire,
        |call, _| Ok(WireContextCall::Direct(ContextCall::StartStep(call.into())));
    "await_step" => AwaitStepCall, answer StepOutcomeWire,
        |call, _| Ok(WireContextCall::Direct(ContextCall::AwaitStep(call.handle.into())));
    "run_inline_step" => InlineStepCallWire, answer StepOutcomeWire,
        |call, _| Ok(WireContextCall::Direct(ContextCall::RunInlineStep(call.into())));
    "run_database_step" => DatabaseStepCallWire, answer StepOutcomeWire,
        |call, _| Ok(WireContextCall::Direct(ContextCall::RunDatabaseStep(call.into())));
    "step_statement" => StepStatementCall, answer StatementOutcomeWire,
        |call, _| {
            let (tx, statement) = call.into_parts();
            Ok(WireContextCall::Direct(ContextCall::StepStatement { tx, statement }))
        };
    "run_child" => ChildCall, answer StepOutcomeWire,
        |call, _| Ok(WireContextCall::Direct(ContextCall::RunChild(call.into())));
    "start_child" => ChildCall, answer HandleWire,
        |call, _| Ok(WireContextCall::Direct(ContextCall::StartChild(call.into())));
    "sleep" => SleepCall, answer NoMembers,
        |call, _| Ok(WireContextCall::Direct(ContextCall::Sleep(call.into())));
    "stop_steps" => StopStepsCall, answer NoMembers,
        |call, _| Ok(WireContextCall::Direct(ContextCall::StopSteps(call.handles.0.into_iter().map(Into::into).collect())));
    "record_begin" => EmptyCall, answer RecordBegunWire,
        |_, _| Ok(WireContextCall::Direct(ContextCall::RecordBegin));
    "record_finish" => RecordFinishCall, answer StepOutcomeWire,
        |call, handle| match handle.take_record_slot(call.slot.0) {
            Some(slot) => Ok(WireContextCall::Direct(ContextCall::RecordFinish { slot, computed: call.computed.into() })),
            None => Err(CallUnread::RecordSlotNotHeld { number: call.slot.0 }),
        };
    "patch_applies" => PatchAppliesCall, answer bool,
        |call, _| Ok(WireContextCall::Direct(ContextCall::PatchApplies(call.patch_id.0)));
    "now" => EmptyCall, answer DateTime<Utc>,
        |_, _| Ok(WireContextCall::Direct(ContextCall::Now));
    "new_id" => EmptyCall, answer Uuid,
        |_, _| Ok(WireContextCall::Direct(ContextCall::NewId));
    "publish" => PublishCall, answer PublishOutcomeWire,
        |call, _| Ok(WireContextCall::Direct(ContextCall::Publish { name: call.name.0, plain_value: call.plain_value.0 }));
    "send" => SendCall, answer RecordedSendWire,
        |call, _| Ok(WireContextCall::Send(call));
    "start" => StartCall, answer RecordedStartWire,
        |call, _| Ok(WireContextCall::Start(call));
    "signal" => SignalCall, answer RecordedSignalWire,
        |call, _| Ok(WireContextCall::Signal(call));
    "signal_or_start" => SignalOrStartCall, answer RecordedSignalOrStartWire,
        |call, _| Ok(WireContextCall::SignalOrStart(call));
    "reply" => ReplyCall, answer RecordedReplyWire,
        |call, _| Ok(WireContextCall::Direct(ContextCall::Reply {
            received: call.received.into(),
            plain_value: call.plain_value.0,
        }));
    "request_end" => RequestEndCall, answer RecordedEndRequestWire,
        |call, _| Ok(WireContextCall::RequestEnd(call));
    "command_workflow_run" => CommandCall, answer RecordedCommandWire,
        |call, _| Ok(WireContextCall::CommandWorkflowRun(call));
    "cancel_task_run" => CancelTaskCall, answer RecordedCancelWire,
        |call, _| Ok(WireContextCall::CancelTaskRun(call));
    "read_other_run" => ReadOtherRunCall, answer RecordedReadWire,
        |call, _| Ok(WireContextCall::ReadOtherRun(call));
    "wait_first" => WaitFirstCall, answer WaitFirstAnswerWire,
        |call, _| Ok(WireContextCall::WaitFirst(call));
    "wait_all" => WaitAllCall, answer WaitAllAnswerWire,
        |call, _| Ok(WireContextCall::WaitAll(call));
}

/// Reads the wire call of the metadata at `from` (the root of the metadata). A
/// `record_finish` takes the record slot that the handle holds.
///
/// Errors: [`CallUnread`].
pub fn read_context_call(
    from: &Reader<'_>,
    handle: &DurableContextHandle,
) -> Result<WireContextCall, CallUnread> {
    let name = from.member(CALL_TAG)?;
    read_named_call(&name, from, handle)
}
