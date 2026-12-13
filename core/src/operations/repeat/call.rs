//! The call that a repeat runs again, and the answer that it gives.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::broker::repeat::{
    decode_text_form, OutcomeUnknownTaskSend, OutcomeUnknownTaskSendBatch,
    OutcomeUnknownWorkflowStart, OutcomeUnknownWorkflowStartBatch, TextFormError, TextFormKind,
};
use crate::catalog::InvalidCallCode;
use crate::client::Connected;
use crate::operations::sends::signals::{SignalOrStartWorkflow, SignalWorkflow};
use crate::operations::sends::task_send::{RerunTaskRun, SendTask, SendTaskBatch};
use crate::operations::sends::workflow_start::{
    RerunWorkflowRun, StartWorkflow, StartWorkflowBatch,
};
use crate::operations::{
    CallMode, CallName, CallSite, CoreOperation, LostCallRecord, LostReplyRepair,
    OperationFuture, StatementAccess,
};
use crate::refusal::convert::RefusalOf;
use crate::refusal::{CallField, Failure, Refusal, RefusalCode, RefusalKind, SubjectTarget};
use crate::text_forms::signal::OutcomeUnknownSignal;
use crate::text_forms::signal_or_start::OutcomeUnknownSignalOrStart;
use crate::text_forms::task_rerun::OutcomeUnknownTaskRerun;
use crate::text_forms::workflow_rerun::LostWorkflowRerun;
use crate::text_forms::{subtag_of_text, LostCallSubtag};
use crate::workflow_engine::signals::prepare_held_signal_or_start;

/// The refusals that a repeat may answer.
pub(super) const REPEAT_REFUSALS: &[RefusalCode] = &[];

/// The call that a repeat runs again: one variant for each repeatable call.
#[derive(Debug, Clone)]
pub enum RepeatedCall {
    TaskSend(SendTask),
    TaskSendBatch(SendTaskBatch),
    WorkflowStart(StartWorkflow),
    WorkflowStartBatch(StartWorkflowBatch),
    Signal(SignalWorkflow),
    SignalOrStart(SignalOrStartWorkflow),
    TaskRerun(RerunTaskRun),
    WorkflowRerun(RerunWorkflowRun),
}

/// What a repeat answers when the first copy committed: the stored first
/// answer of the call, one variant for each repeatable call.
#[derive(Debug, Clone)]
pub enum RepeatAnswer {
    TaskSend(<SendTask as CoreOperation>::Answer),
    TaskSendBatch(<SendTaskBatch as CoreOperation>::Answer),
    WorkflowStart(<StartWorkflow as CoreOperation>::Answer),
    WorkflowStartBatch(<StartWorkflowBatch as CoreOperation>::Answer),
    Signal(<SignalWorkflow as CoreOperation>::Answer),
    SignalOrStart(<SignalOrStartWorkflow as CoreOperation>::Answer),
    TaskRerun(<RerunTaskRun as CoreOperation>::Answer),
    WorkflowRerun(<RerunWorkflowRun as CoreOperation>::Answer),
}

/// The site of the decode of a lost call text: it reads and writes nothing.
fn decode_site() -> CallSite {
    CallSite {
        call: CallName::Repeat,
        access: StatementAccess::ReadOnly,
        lost_reply: LostReplyRepair::ReadOnly,
    }
}

impl RepeatedCall {
    /// Reads the text of a lost call.
    ///
    /// Errors: the failure of the text form (an `InvalidCall` for the field
    /// `lost`), or of the build of the request again.
    pub(super) fn of_text(text: &str) -> Result<Self, Failure> {
        let site = decode_site();
        let refused = |error: TextFormError| error.failure(&site);
        let payload = decode_text_form(TextFormKind::OutcomeUnknown, text).map_err(refused)?;
        match payload.first() {
            Some(b'{') => Self::of_command(&payload),
            Some(_) | None => {
                let subtag = subtag_of_text(text).map_err(refused)?;
                Self::of_subtag(subtag, text, &site)
            }
        }
    }

    fn of_subtag(
        subtag: LostCallSubtag,
        text: &str,
        site: &CallSite,
    ) -> Result<Self, Failure> {
        let refused = |error: TextFormError| error.failure(site);
        let built = |refusal: Refusal| Failure::Refused {
            kind: refusal.kind,
            detail: refusal.detail,
        };
        match subtag {
            LostCallSubtag::TaskSend => {
                let lost = OutcomeUnknownTaskSend::parse(text).map_err(refused)?;
                SendTask::of_prepared(lost.send)
                    .map(Self::TaskSend)
                    .map_err(built)
            }
            LostCallSubtag::TaskSendBatch => {
                let lost = OutcomeUnknownTaskSendBatch::parse(text).map_err(refused)?;
                SendTaskBatch::of_prepared(lost.batch)
                    .map(Self::TaskSendBatch)
                    .map_err(built)
            }
            LostCallSubtag::WorkflowStart => {
                let lost = OutcomeUnknownWorkflowStart::parse(text).map_err(refused)?;
                StartWorkflow::of_prepared(lost.start)
                    .map(Self::WorkflowStart)
                    .map_err(built)
            }
            LostCallSubtag::WorkflowStartBatch => {
                let lost = OutcomeUnknownWorkflowStartBatch::parse(text).map_err(refused)?;
                StartWorkflowBatch::of_prepared(lost.batch)
                    .map(Self::WorkflowStartBatch)
                    .map_err(built)
            }
            LostCallSubtag::Signal => {
                let lost = OutcomeUnknownSignal::parse(text).map_err(refused)?;
                SignalWorkflow::of_prepared(lost.signal)
                    .map(Self::Signal)
                    .map_err(built)
            }
            LostCallSubtag::SignalOrStart => {
                let lost = OutcomeUnknownSignalOrStart::parse(text).map_err(refused)?;
                let prepared = prepare_held_signal_or_start(lost.start, lost.signal)
                    .map_err(|error| error.failure(site))?;
                SignalOrStartWorkflow::of_prepared(prepared)
                    .map(Self::SignalOrStart)
                    .map_err(built)
            }
            LostCallSubtag::TaskRerun => {
                let lost = OutcomeUnknownTaskRerun::parse(text).map_err(refused)?;
                RerunTaskRun::prepare(lost.request)
                    .map(Self::TaskRerun)
                    .map_err(built)
            }
            LostCallSubtag::WorkflowRerun => {
                let lost = LostWorkflowRerun::parse(text).map_err(refused)?;
                RerunWorkflowRun::new(lost.request)
                    .map(Self::WorkflowRerun)
                    .map_err(built)
            }
        }
    }

    fn of_command(_payload: &[u8]) -> Result<Self, Failure> {
        Err(Failure::refused(
            RefusalKind::InvalidCall {
                code: InvalidCallCode::TextFormMalformed,
                field: CallField::Lost,
            },
            "a command record is not read yet",
        ))
    }

    /// The target that a refusal of the repeat names.
    pub(super) fn target(&self) -> SubjectTarget {
        match self {
            Self::TaskSend(call) => call.target(),
            Self::TaskSendBatch(call) => call.target(),
            Self::WorkflowStart(call) => call.target(),
            Self::WorkflowStartBatch(call) => call.target(),
            Self::Signal(call) => call.target(),
            Self::SignalOrStart(call) => call.target(),
            Self::TaskRerun(call) => call.target(),
            Self::WorkflowRerun(call) => call.target(),
        }
    }

    /// The record of the first call: it repairs a lost reply of the repeat.
    pub(super) fn lost_call(&self) -> LostCallRecord {
        let repair = match self {
            Self::TaskSend(call) => call.lost_reply(),
            Self::TaskSendBatch(call) => call.lost_reply(),
            Self::WorkflowStart(call) => call.lost_reply(),
            Self::WorkflowStartBatch(call) => call.lost_reply(),
            Self::Signal(call) => call.lost_reply(),
            Self::SignalOrStart(call) => call.lost_reply(),
            Self::TaskRerun(call) => call.lost_reply(),
            Self::WorkflowRerun(call) => call.lost_reply(),
        };
        match repair {
            LostReplyRepair::Repeat(record) => record,
            LostReplyRepair::ReadOnly | LostReplyRepair::CallAgain => {
                unreachable!("a repeatable call is repaired by its record")
            }
        }
    }

    /// Runs the first call again under `mode`.
    pub(super) fn apply<'a>(
        self,
        on: &'a Connected,
        mode: CallMode,
    ) -> OperationFuture<'a, RepeatAnswer> {
        Box::pin(async move {
            match self {
                Self::TaskSend(call) => call.apply(on, mode).await.map(RepeatAnswer::TaskSend),
                Self::TaskSendBatch(call) => {
                    call.apply(on, mode).await.map(RepeatAnswer::TaskSendBatch)
                }
                Self::WorkflowStart(call) => {
                    call.apply(on, mode).await.map(RepeatAnswer::WorkflowStart)
                }
                Self::WorkflowStartBatch(call) => call
                    .apply(on, mode)
                    .await
                    .map(RepeatAnswer::WorkflowStartBatch),
                Self::Signal(call) => call.apply(on, mode).await.map(RepeatAnswer::Signal),
                Self::SignalOrStart(call) => {
                    call.apply(on, mode).await.map(RepeatAnswer::SignalOrStart)
                }
                Self::TaskRerun(call) => call.apply(on, mode).await.map(RepeatAnswer::TaskRerun),
                Self::WorkflowRerun(call) => {
                    call.apply(on, mode).await.map(RepeatAnswer::WorkflowRerun)
                }
            }
        })
    }
}
