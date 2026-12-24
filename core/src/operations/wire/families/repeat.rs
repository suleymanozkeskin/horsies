//! The operation `Repeat` on the wire (v9 `app.repeat`).
//!
//! The request is the text of the lost call, in one raw value slot: the text
//! that the refusal `OutcomeUnknown` carries. The answer is the first answer
//! of the lost call, tagged by the call that it answers, with the state of
//! the first call.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::catalog::InvalidCallCode;
use crate::core::defaults::TEXT_FORM_MAX_OUTCOME_UNKNOWN;
use crate::operations::operation::EarlierCall;
use crate::operations::repeat::{
    FirstCall, LostCallUnreadable, Repeat, RepeatAnswer, RepeatedAnswer,
};
use crate::operations::sends::signals::{SignalOrStartWorkflow, SignalWorkflow};
use crate::operations::sends::task_send::{RerunTaskRun, SendTask, SendTaskBatch};
use crate::operations::sends::workflow_start::{
    RerunWorkflowRun, StartWorkflow, StartWorkflowBatch,
};
use crate::operations::wire::operation::{
    built, BuildContext, BuildFuture, ReachedFrom, WireCallKind, WireOperation,
};
use crate::refusal::{CallField, SubjectTarget};
use serde_json::Value;

use crate::operations::wire::read::{ReadFailure, ReadWire, Reader, ShapeCause};
use crate::operations::wire::scalars::RawBytes;
use crate::operations::wire::shape::{WireShape, WireType};
use crate::operations::wire::write::{WireOut, WriteWire};
use crate::operations::CoreOperation;
use crate::{wire_answer_rw, wire_request, wire_union_rw};

crate::wire_family!(Repeat);

/// The text of a lost call in a raw value slot, read into the repeat of its
/// first call.
///
/// Reading fails as a shape defect: the client library takes the text from the
/// refusal `OutcomeUnknown`, which the core wrote. The record of a command that an
/// earlier version wrote is `InvalidCall` (`TEXT_OF_ANOTHER_KIND`): no repeat runs
/// a command.
#[derive(Debug, Clone)]
pub struct LostCallArgument {
    /// The repeat that the text reads into.
    pub repeat: Repeat,
    /// The text that was read, as the refusal `OutcomeUnknown` wrote it.
    text: String,
}

impl LostCallArgument {
    /// The argument of the lost call text `text`, as the refusal
    /// `OutcomeUnknown` wrote it.
    ///
    /// Errors: [`LostCallUnreadable`] for a text that is no `OutcomeUnknown`
    /// text form of a repeatable call.
    pub fn of_text(text: &str) -> Result<Self, LostCallUnreadable> {
        Repeat::of_text(text).map(|repeat| Self {
            repeat,
            text: text.to_owned(),
        })
    }
}

impl WireShape for LostCallArgument {
    const SHAPE: WireType = <RawBytes<TEXT_FORM_MAX_OUTCOME_UNKNOWN> as WireShape>::SHAPE;
}

impl ReadWire for LostCallArgument {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let bytes = RawBytes::<TEXT_FORM_MAX_OUTCOME_UNKNOWN>::read(from)?;
        let text =
            std::str::from_utf8(&bytes.0).map_err(|_| from.shape(ShapeCause::SlotNotUtf8))?;
        let text = text.to_owned();
        Repeat::of_text(&text)
            .map(|repeat| Self { repeat, text })
            .map_err(|error| match error {
                LostCallUnreadable::OfACommand => {
                    from.refuse(InvalidCallCode::TextOfAnotherKind, error.to_string())
                }
                LostCallUnreadable::TextForm(_) | LostCallUnreadable::RequestNotBuilt { .. } => {
                    tracing::error!(%error, "the lost call text of a repeat is not readable: {error}");
                    from.shape(ShapeCause::LostCallUnreadable)
                }
            })
    }
}

impl WriteWire for LostCallArgument {
    fn write(&self, out: &mut WireOut) -> Value {
        RawBytes::<TEXT_FORM_MAX_OUTCOME_UNKNOWN>(self.text.clone().into_bytes()).write(out)
    }
}

/// The request of `repeat`.
#[derive(Debug, Clone)]
pub struct RepeatRequest {
    pub lost: LostCallArgument,
}

wire_request!(RepeatRequest {
    lost: LostCallArgument => CallField::Lost,
});

impl WireOperation for Repeat {
    const NAME: &'static str = "repeat";
    const REACHED_FROM: ReachedFrom = ReachedFrom::AppAndAttempt;
    type Request = RepeatRequest;
    const KIND: WireCallKind = WireCallKind::Write;

    fn target_of(request: &Self::Request) -> SubjectTarget {
        crate::operations::CoreOperation::target(&request.lost.repeat)
    }

    fn earlier_call_of(request: &Self::Request) -> EarlierCall {
        crate::operations::CoreOperation::earlier_call(&request.lost.repeat)
    }

    fn build<'a>(request: RepeatRequest, _context: &'a BuildContext<'a>) -> BuildFuture<'a, Self> {
        built(request.lost.repeat)
    }
}

wire_answer_rw!(RepeatAnswer {
    first_call_committed: bool = |repaired| matches!(repaired.first_call, FirstCall::Committed),
    repaired: RepeatedAnswer = |repaired| repaired.answer.clone(),
} reads RepeatAnswer {
    answer: repaired,
    first_call: match first_call_committed {
        true => FirstCall::Committed,
        false => FirstCall::AppliedByRepeat,
    },
});

wire_union_rw!(RepeatedAnswer, "call", {
    RepeatedAnswer::TaskSend(answer) => "send_task" {
        answer: <SendTask as CoreOperation>::Answer = Clone::clone(answer),
    } => RepeatedAnswer::TaskSend(answer),
    RepeatedAnswer::TaskSendBatch(answer) => "send_task_batch" {
        answer: <SendTaskBatch as CoreOperation>::Answer = Clone::clone(answer),
    } => RepeatedAnswer::TaskSendBatch(answer),
    RepeatedAnswer::WorkflowStart(answer) => "start_workflow" {
        answer: <StartWorkflow as CoreOperation>::Answer = Clone::clone(answer),
    } => RepeatedAnswer::WorkflowStart(answer),
    RepeatedAnswer::WorkflowStartBatch(answer) => "start_workflow_batch" {
        answer: <StartWorkflowBatch as CoreOperation>::Answer = Clone::clone(answer),
    } => RepeatedAnswer::WorkflowStartBatch(answer),
    RepeatedAnswer::Signal(answer) => "signal_workflow" {
        answer: <SignalWorkflow as CoreOperation>::Answer = Clone::clone(answer),
    } => RepeatedAnswer::Signal(answer),
    RepeatedAnswer::SignalOrStart(answer) => "signal_or_start_workflow" {
        answer: <SignalOrStartWorkflow as CoreOperation>::Answer = Clone::clone(answer),
    } => RepeatedAnswer::SignalOrStart(answer),
    RepeatedAnswer::TaskRerun(answer) => "rerun_task_run" {
        answer: <RerunTaskRun as CoreOperation>::Answer = Clone::clone(answer),
    } => RepeatedAnswer::TaskRerun(answer),
    RepeatedAnswer::WorkflowRerun(answer) => "rerun_workflow_run" {
        answer: <RerunWorkflowRun as CoreOperation>::Answer = Clone::clone(answer),
    } => RepeatedAnswer::WorkflowRerun(answer),
});

#[cfg(test)]
mod command_tests;
#[cfg(test)]
mod tests;
