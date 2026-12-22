//! `end_hooks`: the runs that the end hooks of a run, or of one step of a run,
//! started.
//!
//! Two operations, because the two calls answer different refusals: the hooks
//! of a run name no step.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::broker::workflow_reads::{locate_workflow_run, WorkflowReadOutcome};
use crate::catalog::InvalidCallCode;
use crate::client::Connected;
use crate::operations::reads::answers::EndHooksAnswer;
use crate::operations::reads::context::{
    invalid_call, read_contract_broken, read_failure, until_closed, ReadContext,
};
use crate::operations::reads::convert::workflow_absent_failure;
use crate::operations::reads::refusals::{refusal_set, READ_REFUSAL_CODES};
use crate::operations::reads::target::{
    check_workflow_definition, ExpectedDefinition, ExpectedForm, ExpectedWorkflow,
};
use crate::operations::wire::families::reads::StepAddress;
use crate::operations::{
    sealed, CallMode, CallName, CoreOperation, LostReplyRepair, OperationFuture,
};
use crate::refusal::{
    CallField, Failure, RefusalCode, RefusalKind, RunId, SubjectTarget, WorkflowRunId,
};
use crate::workflow_engine::hooks::read::{read_end_hooks, EndHooksRead, EndHooksSubject};

/// `end_hooks` of a run: the hooks of the run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadRunEndHooks {
    pub run: WorkflowRunId,
    pub expected: ExpectedDefinition,
    pub form: ExpectedForm,
}

/// `step_end_hooks`: the hooks of one step of a run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadStepEndHooks {
    pub run: WorkflowRunId,
    pub expected: ExpectedDefinition,
    pub form: ExpectedForm,
    pub step: StepAddress,
}

/// The refusals of the end hooks of a step.
const STEP_HOOKS_REFUSALS: &[RefusalCode] = refusal_set![
    READ_REFUSAL_CODES,
    [
        RefusalCode::StepNotInGraph,
        RefusalCode::StepNotRecordedYet,
        RefusalCode::GraphNotBuiltYet,
        RefusalCode::NodeIdOnDurableFunctionRun,
        RefusalCode::TextSizeOutOfRange,
        RefusalCode::CountOutOfRange,
    ]
];

/// What the read of the hooks of a subject answers, as an answer or a refusal.
fn hooks_answer(read: EndHooksRead, run: WorkflowRunId) -> Result<EndHooksAnswer, Failure> {
    match read {
        EndHooksRead::Started(runs) => Ok(EndHooksAnswer::Started(runs)),
        EndHooksRead::SubjectNotEnded => Ok(EndHooksAnswer::SubjectNotEnded),
        EndHooksRead::StepNotRecordedYet => Err(Failure::refused(
            RefusalKind::StepNotRecordedYet,
            "the durable function run has not recorded this step",
        )),
        EndHooksRead::StepNotInGraph => Err(Failure::refused(
            RefusalKind::StepNotInGraph,
            "the graph has no such node",
        )),
        EndHooksRead::NodeIdOnDurableFunctionRun => Err(invalid_call(
            InvalidCallCode::NodeIdOnDurableFunctionRun,
            CallField::Step,
            "a durable function run has no node ids; address the step by its number",
        )),
        EndHooksRead::GraphNotBuiltYet => Err(Failure::refused(
            RefusalKind::GraphNotBuiltYet,
            "the graph run has not built its shape yet",
        )),
        EndHooksRead::Absent(reason) => {
            Err(workflow_absent_failure(reason, &run.uuid().to_string()))
        }
    }
}

async fn read_hooks(
    on: &Connected,
    call: CallName,
    run: WorkflowRunId,
    (expected, form): (ExpectedDefinition, ExpectedForm),
    subject: EndHooksSubject,
) -> Result<EndHooksAnswer, Failure> {
    let ctx = ReadContext::open(on, call)?;
    let expected = ExpectedWorkflow {
        definition: &expected,
        form,
    };
    check_workflow_definition(&ctx, call, run, expected).await?;
    let located = locate_workflow_run(ctx.pool(), ctx.log(), run.uuid())
        .await
        .map_err(|error| read_failure(call, error))?;
    let location = match located {
        WorkflowReadOutcome::Found(location) => location,
        WorkflowReadOutcome::Absent(reason) => {
            return Err(workflow_absent_failure(reason, &run.uuid().to_string()))
        }
    };
    let read = read_end_hooks(ctx.pool(), ctx.log(), location, &subject)
        .await
        .map_err(|error| read_failure(call, error))?;
    match (&subject, &read) {
        (
            EndHooksSubject::Run,
            EndHooksRead::StepNotRecordedYet
            | EndHooksRead::StepNotInGraph
            | EndHooksRead::NodeIdOnDurableFunctionRun,
        ) => Err(read_contract_broken()),
        (EndHooksSubject::Run | EndHooksSubject::Step(_), _) => hooks_answer(read, run),
    }
}

impl sealed::Sealed for ReadRunEndHooks {}

impl CoreOperation for ReadRunEndHooks {
    const CALL: CallName = CallName::EndHooks;
    const REFUSALS: &'static [RefusalCode] = &READ_REFUSAL_CODES;
    type Answer = EndHooksAnswer;

    fn target(&self) -> SubjectTarget {
        SubjectTarget::Run(RunId::Workflow(self.run))
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::ReadOnly
    }

    fn apply<'a>(self, on: &'a Connected, _mode: CallMode) -> OperationFuture<'a, EndHooksAnswer> {
        Box::pin(until_closed(
            on,
            Self::CALL,
            read_hooks(
                on,
                Self::CALL,
                self.run,
                (self.expected, self.form),
                EndHooksSubject::Run,
            ),
        ))
    }
}

impl sealed::Sealed for ReadStepEndHooks {}

impl CoreOperation for ReadStepEndHooks {
    const CALL: CallName = CallName::EndHooks;
    const REFUSALS: &'static [RefusalCode] = STEP_HOOKS_REFUSALS;
    type Answer = EndHooksAnswer;

    fn target(&self) -> SubjectTarget {
        SubjectTarget::Run(RunId::Workflow(self.run))
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::ReadOnly
    }

    fn apply<'a>(self, on: &'a Connected, _mode: CallMode) -> OperationFuture<'a, EndHooksAnswer> {
        Box::pin(until_closed(
            on,
            Self::CALL,
            read_hooks(
                on,
                Self::CALL,
                self.run,
                (self.expected, self.form),
                EndHooksSubject::Step(self.step.into()),
            ),
        ))
    }
}
