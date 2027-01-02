//! `state`: the facts of one run now.
//!
//! One operation for each kind of run, so each answers its own public state
//! ([`PublicTaskRunState`], [`PublicWorkflowRunState`]). The stored record
//! (with its database-only facts) is read by [`task_detail`] and
//! [`workflow_detail`], which internal callers use. An erased value stays
//! inside the answer: a state read has no `ValueErased` refusal.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::operations::reads::context::{read_contract_broken, until_closed, ReadContext};
use crate::operations::reads::refusals::READ_REFUSAL_CODES;
use crate::operations::reads::target::{
    task_detail, workflow_detail, ExpectedDefinition, ExpectedForm, ExpectedWorkflow,
};
use crate::operations::{
    CallMode, CallName, CoreOperation, LostReplyRepair, NoWaitOperation, OperationFuture,
};
use perennial_core_model::core::operation_form::sealed;
use perennial_core_model::refusal::{
    Failure, RefusalCode, RunId, SubjectTarget, TaskRunId, WorkflowRunId,
};
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::public_state::{PublicTaskRunState, PublicWorkflowRunState};

/// `state` of a task run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadTaskState {
    pub run: TaskRunId,
    pub expected: ExpectedDefinition,
}

/// `state` of a workflow run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadWorkflowState {
    pub run: WorkflowRunId,
    pub expected: ExpectedDefinition,
    pub form: ExpectedForm,
}

async fn read_task_state(on: &Connected, op: ReadTaskState) -> Result<PublicTaskRunState, Failure> {
    let ctx = ReadContext::open(on, CallName::State)?;
    let detail = task_detail(on, &ctx, CallName::State, op.run, &op.expected).await?;
    PublicTaskRunState::try_from(&detail).map_err(|_| read_contract_broken())
}

async fn read_workflow_state(
    on: &Connected,
    op: ReadWorkflowState,
) -> Result<PublicWorkflowRunState, Failure> {
    let ctx = ReadContext::open(on, CallName::State)?;
    let expected = ExpectedWorkflow {
        definition: &op.expected,
        form: op.form,
    };
    let detail = workflow_detail(on, &ctx, CallName::State, op.run, expected).await?;
    PublicWorkflowRunState::try_from(&detail).map_err(|_| read_contract_broken())
}

impl perennial_core_model::core::operation_form::sealed::Sealed for ReadTaskState {}

impl CoreOperation for ReadTaskState {
    const CALL: CallName = CallName::State;
    const REFUSALS: &'static [RefusalCode] = &READ_REFUSAL_CODES;
    type Answer = PublicTaskRunState;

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
    ) -> OperationFuture<'a, PublicTaskRunState> {
        Box::pin(until_closed(on, Self::CALL, read_task_state(on, self)))
    }
}

impl NoWaitOperation for ReadTaskState {}

impl perennial_core_model::core::operation_form::sealed::Sealed for ReadWorkflowState {}

impl CoreOperation for ReadWorkflowState {
    const CALL: CallName = CallName::State;
    const REFUSALS: &'static [RefusalCode] = &READ_REFUSAL_CODES;
    type Answer = PublicWorkflowRunState;

    fn target(&self) -> SubjectTarget {
        SubjectTarget::Run(RunId::Workflow(self.run))
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::ReadOnly
    }

    fn apply<'a>(
        self,
        on: &'a Connected,
        _mode: CallMode,
    ) -> OperationFuture<'a, PublicWorkflowRunState> {
        Box::pin(until_closed(on, Self::CALL, read_workflow_state(on, self)))
    }
}

impl NoWaitOperation for ReadWorkflowState {}
