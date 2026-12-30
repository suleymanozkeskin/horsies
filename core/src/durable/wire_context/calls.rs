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

use crate::durable::wire_context::answers::{
    RecordBegunWire, RecordedSendWire, RecordedSignalOrStartWire, RecordedSignalWire,
    RecordedStartWire, StatementOutcomeWire,
};
use crate::durable::wire_context::members::{HandleWire, StartedChildWire, StepOutcomeWire};
use crate::durable::wire_context::requests::{
    AwaitStepCall, CancelTaskCall, ChildCall, CommandCall, DatabaseStepCallWire, EmptyCall,
    InlineStepCallWire, PatchAppliesCall, PublishCall, ReadOtherRunCall, RecordFinishCall,
    ReplyCall, RequestEndCall, SendCall, SignalCall, SignalOrStartCall, SleepCall, StartCall,
    StartStepsCall, StepStatementCall, StopStepsCall, TaskStepCall, WaitAllCall, WaitFirstCall,
};
use crate::durable::wire_context::scalars::{NoMembers, ReadArguments};
use crate::durable::wire_context::wait_answers::{
    RecordedCancelWire, RecordedCommandWire, RecordedEndRequestWire, RecordedReadWire,
    WaitAllAnswerWire, WaitFirstAnswerWire,
};
use crate::host::{ContextCall, ContextCallName, DurableContextHandle};
use perennial_core_model::core::defaults::BATCH_ITEM_MAXIMUM;
use perennial_core_model::wire::read::{
    ReadFailure, Reader, ShapeCause, ShapeRefused, ValueRefused,
};
use perennial_core_model::wire::scalars::Items;
use perennial_core_model::wire::shape::{WireField, WireShape, WireType, WireVariant};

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
    /// A value outside the bound of its wire type, in an argument of `call`:
    /// the call is refused, as a typed method refuses a value outside its
    /// bound.
    Value {
        call: ContextCallName,
        refused: ValueRefused,
    },
    /// A `record_finish` names a slot that no `record_begin` of the body
    /// holds: a defect of the client library.
    RecordSlotNotHeld { number: u64 },
}

impl CallUnread {
    /// The failure of the read of the arguments of `call`. Pure.
    pub(crate) fn in_call(call: ContextCallName, failure: ReadFailure) -> Self {
        match failure {
            ReadFailure::Shape(shape) => Self::Shape(shape),
            ReadFailure::Value(refused) => Self::Value { call, refused },
        }
    }

    /// The failure of the read of the member [`CALL_TAG`]. Pure.
    ///
    /// Panics (a defect, with the refusal) for a refused value: the name of a
    /// call is one of a closed set, and it has no bound.
    fn at_the_tag(failure: ReadFailure) -> Self {
        match failure {
            ReadFailure::Shape(shape) => Self::Shape(shape),
            ReadFailure::Value(refused) => {
                panic!("the name of a context call was read as a bounded value: {refused:?}")
            }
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

impl WireContextCall {
    /// The name of the call. Pure.
    pub const fn name(&self) -> ContextCallName {
        match self {
            Self::Direct(call) => call.name(),
            Self::Send(_) => ContextCallName::Send,
            Self::Start(_) => ContextCallName::Start,
            Self::Signal(_) => ContextCallName::Signal,
            Self::SignalOrStart(_) => ContextCallName::SignalOrStart,
            Self::RequestEnd(_) => ContextCallName::RequestEnd,
            Self::CommandWorkflowRun(_) => ContextCallName::CommandWorkflowRun,
            Self::CancelTaskRun(_) => ContextCallName::CancelTaskRun,
            Self::ReadOtherRun(_) => ContextCallName::ReadOtherRun,
            Self::WaitFirst(_) => ContextCallName::WaitFirst,
            Self::WaitAll(_) => ContextCallName::WaitAll,
        }
    }
}

/// The conversion of the members of a call into the parsed wire call. It may
/// read the handle (a held record slot).
type IntoCall<R> = fn(R, &DurableContextHandle) -> Result<WireContextCall, CallUnread>;

/// The table of the context calls.
macro_rules! context_calls {
    ( $( $text:literal $name:ident => $record:ty, answer $answer:ty, $convert:expr; )+ ) => {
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
            match name.text().map_err(CallUnread::at_the_tag)? {
                $( $text => {
                    let unread = |failure| CallUnread::in_call(ContextCallName::$name, failure);
                    only_call_members(from, <$record>::NAMES).map_err(unread)?;
                    let record = <$record as ReadArguments>::read_arguments(from).map_err(unread)?;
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
    "run_step" RunStep => TaskStepCall, answer StepOutcomeWire,
        |call, _| Ok(WireContextCall::Direct(ContextCall::RunStep(call.into())));
    "start_step" StartStep => TaskStepCall, answer HandleWire,
        |call, _| Ok(WireContextCall::Direct(ContextCall::StartStep(call.into())));
    "start_steps" StartSteps => StartStepsCall, answer Items<HandleWire, BATCH_ITEM_MAXIMUM>,
        |call, _| Ok(WireContextCall::Direct(ContextCall::StartSteps(call.into())));
    "await_step" AwaitStep => AwaitStepCall, answer StepOutcomeWire,
        |call, _| Ok(WireContextCall::Direct(ContextCall::AwaitStep(call.handle.into())));
    "run_inline_step" RunInlineStep => InlineStepCallWire, answer StepOutcomeWire,
        |call, _| Ok(WireContextCall::Direct(ContextCall::RunInlineStep(call.into())));
    "run_database_step" RunDatabaseStep => DatabaseStepCallWire, answer StepOutcomeWire,
        |call, _| Ok(WireContextCall::Direct(ContextCall::RunDatabaseStep(call.into())));
    "step_statement" StepStatement => StepStatementCall, answer StatementOutcomeWire,
        |call, _| {
            let (tx, statement) = call.into_parts();
            Ok(WireContextCall::Direct(ContextCall::StepStatement { tx, statement }))
        };
    "run_child" RunChild => ChildCall, answer StepOutcomeWire,
        |call, _| Ok(WireContextCall::Direct(ContextCall::RunChild(call.into())));
    "start_child" StartChild => ChildCall, answer StartedChildWire,
        |call, _| Ok(WireContextCall::Direct(ContextCall::StartChild(call.into())));
    "sleep" Sleep => SleepCall, answer NoMembers,
        |call, _| Ok(WireContextCall::Direct(ContextCall::Sleep(call.into())));
    "stop_steps" StopSteps => StopStepsCall, answer NoMembers,
        |call, _| Ok(WireContextCall::Direct(ContextCall::StopSteps(call.handles.0.into_iter().map(Into::into).collect())));
    "record_begin" RecordBegin => EmptyCall, answer RecordBegunWire,
        |_, _| Ok(WireContextCall::Direct(ContextCall::RecordBegin));
    "record_finish" RecordFinish => RecordFinishCall, answer StepOutcomeWire,
        |call, handle| match handle.take_record_slot(call.slot.0) {
            Some(slot) => Ok(WireContextCall::Direct(ContextCall::RecordFinish { slot, computed: call.computed.into() })),
            None => Err(CallUnread::RecordSlotNotHeld { number: call.slot.0 }),
        };
    "patch_applies" PatchApplies => PatchAppliesCall, answer bool,
        |call, _| Ok(WireContextCall::Direct(ContextCall::PatchApplies(call.patch_id.0)));
    "now" Now => EmptyCall, answer DateTime<Utc>,
        |_, _| Ok(WireContextCall::Direct(ContextCall::Now));
    "new_id" NewId => EmptyCall, answer Uuid,
        |_, _| Ok(WireContextCall::Direct(ContextCall::NewId));
    "publish" Publish => PublishCall, answer NoMembers,
        |call, _| Ok(WireContextCall::Direct(ContextCall::Publish { name: call.name.0, plain_value: call.plain_value.into_bytes() }));
    "send" Send => SendCall, answer RecordedSendWire,
        |call, _| Ok(WireContextCall::Send(call));
    "start" Start => StartCall, answer RecordedStartWire,
        |call, _| Ok(WireContextCall::Start(call));
    "signal" Signal => SignalCall, answer RecordedSignalWire,
        |call, _| Ok(WireContextCall::Signal(call));
    "signal_or_start" SignalOrStart => SignalOrStartCall, answer RecordedSignalOrStartWire,
        |call, _| Ok(WireContextCall::SignalOrStart(call));
    "reply" Reply => ReplyCall, answer NoMembers,
        |call, _| Ok(WireContextCall::Direct(ContextCall::Reply {
            received: call.received.into(),
            plain_value: call.plain_value.into_bytes(),
        }));
    "request_end" RequestEnd => RequestEndCall, answer RecordedEndRequestWire,
        |call, _| Ok(WireContextCall::RequestEnd(call));
    "command_workflow_run" CommandWorkflowRun => CommandCall, answer RecordedCommandWire,
        |call, _| Ok(WireContextCall::CommandWorkflowRun(call));
    "cancel_task_run" CancelTaskRun => CancelTaskCall, answer RecordedCancelWire,
        |call, _| Ok(WireContextCall::CancelTaskRun(call));
    "read_other_run" ReadOtherRun => ReadOtherRunCall, answer RecordedReadWire,
        |call, _| Ok(WireContextCall::ReadOtherRun(call));
    "wait_first" WaitFirst => WaitFirstCall, answer WaitFirstAnswerWire,
        |call, _| Ok(WireContextCall::WaitFirst(call));
    "wait_all" WaitAll => WaitAllCall, answer WaitAllAnswerWire,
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
    let name = from.member(CALL_TAG).map_err(CallUnread::at_the_tag)?;
    read_named_call(&name, from, handle)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The names of [`ContextCallName`] are the names of the table: a refused
    /// call and its quarantine have one name.
    #[test]
    fn the_table_of_the_calls_and_their_names_agree() {
        let of_the_table: Vec<&str> = CONTEXT_CALL_SCHEMAS.iter().map(|call| call.name).collect();
        let of_the_names: Vec<&str> = ContextCallName::ALL
            .into_iter()
            .filter(|call| *call != ContextCallName::NewSegment)
            .map(ContextCallName::text)
            .collect();
        assert_eq!(of_the_table, of_the_names);
    }
}
