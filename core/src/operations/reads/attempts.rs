//! `attempts`: the attempt records of a task run, in attempt order.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::operations::reads::context::{codec_of, read_failure, until_closed, ReadContext};
use crate::operations::reads::convert::task_absent_failure;
use crate::operations::reads::refusals::READ_REFUSAL_CODES;
use crate::operations::reads::target::{check_task_definition, ExpectedDefinition};
use crate::operations::{CallMode, CallName, CoreOperation, LostReplyRepair, OperationFuture};
use perennial_core_model::core::operation_form::sealed;
use perennial_core_model::refusal::{Failure, RefusalCode, RunId, SubjectTarget, TaskRunId};
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::history_reads::read_task_run_attempts;
use perennial_core_store::broker::public_state::PublicTaskAttempts;
use perennial_core_store::history::reads::TaskReadOutcome;

/// `attempts` of a task run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadAttempts {
    pub run: TaskRunId,
    pub expected: ExpectedDefinition,
}

async fn read_attempts(on: &Connected, op: ReadAttempts) -> Result<PublicTaskAttempts, Failure> {
    let call = CallName::Attempts;
    let ctx = ReadContext::open(on, call)?;
    check_task_definition(&ctx, call, op.run, &op.expected).await?;
    let read = read_task_run_attempts(
        ctx.pool(),
        ctx.log(),
        op.run.uuid(),
        None,
        codec_of(on),
        None,
    )
    .await
    .map_err(|error| read_failure(call, error))?;
    match read {
        TaskReadOutcome::Found(attempts) => Ok(PublicTaskAttempts::from(&attempts)),
        TaskReadOutcome::Absent { reason, .. } => {
            Err(task_absent_failure(reason, &op.run.uuid().to_string()))
        }
    }
}

impl perennial_core_model::core::operation_form::sealed::Sealed for ReadAttempts {}

impl CoreOperation for ReadAttempts {
    const CALL: CallName = CallName::Attempts;
    const REFUSALS: &'static [RefusalCode] = &READ_REFUSAL_CODES;
    type Answer = PublicTaskAttempts;

    fn target(&self) -> SubjectTarget {
        SubjectTarget::Run(RunId::Task(self.run))
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::ReadOnly
    }

    fn apply<'a>(
        self,
        on: &'a Connected,
        _mode: CallMode,
    ) -> OperationFuture<'a, PublicTaskAttempts> {
        Box::pin(until_closed(on, Self::CALL, read_attempts(on, self)))
    }
}
