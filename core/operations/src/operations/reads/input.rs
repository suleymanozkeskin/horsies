//! `input`: the stored input of a run, decoded.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::operations::reads::context::{codec_of, read_failure, until_closed, ReadContext};
use crate::operations::reads::convert::{plain_of, task_absent_failure, workflow_absent_failure};
use crate::operations::reads::refusals::{refusal_set, READ_REFUSAL_CODES};
use crate::operations::reads::target::{
    check_task_definition, check_workflow_definition, ExpectedDefinition, ExpectedForm,
    ExpectedWorkflow,
};
use crate::operations::{CallMode, CallName, CoreOperation, LostReplyRepair, OperationFuture};
use perennial_core_model::core::operation_form::sealed;
use perennial_core_model::refusal::{
    Failure, RefusalCode, RunId, SubjectTarget, TaskRunId, WorkflowRunId,
};
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::history_reads::read_task_run_input;
use perennial_core_store::broker::wire_forms::reads_answers::PlainValue;
use perennial_core_store::broker::workflow_reads::{read_workflow_run_input, WorkflowReadOutcome};
use perennial_core_store::history::reads::TaskReadOutcome;

/// `input` of a task run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadTaskInput {
    pub run: TaskRunId,
    pub expected: ExpectedDefinition,
}

/// `input` of a workflow run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadWorkflowInput {
    pub run: WorkflowRunId,
    pub expected: ExpectedDefinition,
    pub form: ExpectedForm,
}

/// The refusals of an input read: the read refusals, and an erased value.
const INPUT_REFUSALS: &[RefusalCode] = refusal_set![READ_REFUSAL_CODES, [RefusalCode::ValueErased]];

async fn read_task_input(on: &Connected, op: ReadTaskInput) -> Result<PlainValue, Failure> {
    let call = CallName::Input;
    let ctx = ReadContext::open(on, call)?;
    check_task_definition(&ctx, call, op.run, &op.expected).await?;
    let read = read_task_run_input(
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
        TaskReadOutcome::Found(found) => plain_of(found.input),
        TaskReadOutcome::Absent { reason, .. } => {
            Err(task_absent_failure(reason, &op.run.uuid().to_string()))
        }
    }
}

async fn read_workflow_input(on: &Connected, op: ReadWorkflowInput) -> Result<PlainValue, Failure> {
    let call = CallName::Input;
    let ctx = ReadContext::open(on, call)?;
    let expected = ExpectedWorkflow {
        definition: &op.expected,
        form: op.form,
    };
    check_workflow_definition(&ctx, call, op.run, expected).await?;
    let read = read_workflow_run_input(ctx.pool(), ctx.log(), op.run.uuid(), None, codec_of(on))
        .await
        .map_err(|error| read_failure(call, error))?;
    match read {
        WorkflowReadOutcome::Found(found) => plain_of(found.input),
        WorkflowReadOutcome::Absent(reason) => {
            Err(workflow_absent_failure(reason, &op.run.uuid().to_string()))
        }
    }
}

impl perennial_core_model::core::operation_form::sealed::Sealed for ReadTaskInput {}

impl CoreOperation for ReadTaskInput {
    const CALL: CallName = CallName::Input;
    const REFUSALS: &'static [RefusalCode] = INPUT_REFUSALS;
    type Answer = PlainValue;

    fn target(&self) -> SubjectTarget {
        SubjectTarget::Run(RunId::Task(self.run))
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::ReadOnly
    }

    fn apply<'a>(self, on: &'a Connected, _mode: CallMode) -> OperationFuture<'a, PlainValue> {
        Box::pin(until_closed(on, Self::CALL, read_task_input(on, self)))
    }
}

impl perennial_core_model::core::operation_form::sealed::Sealed for ReadWorkflowInput {}

impl CoreOperation for ReadWorkflowInput {
    const CALL: CallName = CallName::Input;
    const REFUSALS: &'static [RefusalCode] = INPUT_REFUSALS;
    type Answer = PlainValue;

    fn target(&self) -> SubjectTarget {
        SubjectTarget::Run(RunId::Workflow(self.run))
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::ReadOnly
    }

    fn apply<'a>(self, on: &'a Connected, _mode: CallMode) -> OperationFuture<'a, PlainValue> {
        Box::pin(until_closed(on, Self::CALL, read_workflow_input(on, self)))
    }
}
