//! `wait_reply`: the reply of a workflow run to a signal that the caller sent.
//!
//! A reply owes the notice `run_reply`, and the receiver's end owes `run_done`: the
//! wait wakes at both, and reads each second beside them, for a notice that was lost.
//! A client without a listener reads at the backoff of the broker wait (10 ms, doubled
//! to 1 s).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::operations::reads::answers::ReplyAnswer;
use crate::operations::reads::context::{
    apply_as_outside_wait, codec_of, listener_of, read_contract_broken, read_failure, until_closed,
    ReadContext,
};
use crate::operations::reads::refusals::{
    join_codes, refusal_set, ABSENT_RUN_CODES, DEPLOY_CODES, TRANSIENT_CODES,
};
use crate::operations::wire::families::reads::MaxWait;
use crate::operations::{CallMode, CallName, CoreOperation, LostReplyRepair, OperationFuture};
use perennial_core_model::core::operation_form::sealed;
use perennial_core_model::refusal::{Failure, RefusalCode, RunId, SubjectTarget, WorkflowRunId};
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::good_reads::GoodReads;
use perennial_core_store::broker::wire_forms::reads_answers::PlainValue;
use perennial_core_store::workflow_engine::signals::{
    wait_for_reply_listening, ReplyWaitAnswer, SentSignalRef,
};

/// `wait_reply` for the reply to the signal `sent`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WaitReply {
    pub sent: SentSignalRef,
    pub max_wait: MaxWait,
}

/// The refusals of `wait_reply`: the receiver is absent, the reply value is erased, `max_wait` is out of range, or the database could not serve
/// the call.
const WAIT_REPLY_REFUSALS: &[RefusalCode] = refusal_set![
    TRANSIENT_CODES,
    DEPLOY_CODES,
    ABSENT_RUN_CODES,
    [RefusalCode::ValueErased, RefusalCode::DurationOutOfRange]
];

async fn wait_reply(
    on: &Connected,
    op: WaitReply,
    good_reads: GoodReads,
) -> Result<ReplyAnswer, Failure> {
    let call = CallName::WaitReply;
    let ctx = ReadContext::open(on, call)?;
    let waited = wait_for_reply_listening(
        ctx.pool(),
        listener_of(on),
        ctx.log(),
        codec_of(on),
        (op.sent, op.max_wait.get()),
        &good_reads,
    )
    .await
    .map_err(|error| read_failure(call, error))?;
    Ok(match waited {
        ReplyWaitAnswer::Replied(bytes) => ReplyAnswer::Replied(PlainValue::new(bytes)),
        ReplyWaitAnswer::NotComing {
            cause,
            receiver_end,
        } => match receiver_end.end_kind() {
            Some(receiver_end) => ReplyAnswer::NotComing {
                cause,
                receiver_end,
            },
            None => return Err(read_contract_broken()),
        },
        ReplyWaitAnswer::TimedOut { receiver_state } => ReplyAnswer::TimedOut {
            receiver_state: receiver_state.state_code(),
        },
    })
}

impl perennial_core_model::core::operation_form::sealed::Sealed for WaitReply {}

impl CoreOperation for WaitReply {
    const CALL: CallName = CallName::WaitReply;
    const REFUSALS: &'static [RefusalCode] = WAIT_REPLY_REFUSALS;
    type Answer = ReplyAnswer;

    fn target(&self) -> SubjectTarget {
        SubjectTarget::Run(RunId::Workflow(WorkflowRunId::new(
            self.sent.receiver.workflow_run_id,
        )))
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::ReadOnly
    }

    apply_as_outside_wait!(wait_reply);
}
