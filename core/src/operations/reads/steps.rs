//! `steps` and `step`: the steps of a workflow run.
//!
//! `steps` lists the steps in step order, one page at a time. The core reads the
//! steps of the page, and one more, in one snapshot: the cost of one page does not
//! grow with the steps of the run.
//! `step` reads one step and checks that it is a step of the definition that
//! the ref names.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::broker::workflow_reads::{
    read_workflow_step, read_workflow_steps_in_range, StepRange, StepSelector,
    WorkflowStepOutcomeRead, WorkflowStepReadOutcome, WorkflowStepRecord, WorkflowStepsReadOutcome,
};
use crate::catalog::InvalidCallCode;
use crate::client::Connected;
use crate::operations::reads::answers::{Page, StepsPage};
use crate::operations::reads::context::{
    codec_of, invalid_call, read_failure, until_closed, ReadContext,
};
use crate::operations::reads::convert::{plain_of, workflow_absent_failure};
use crate::operations::reads::paging::{page_within, window_of, ListKind, PageAsked};
use crate::operations::reads::public_state::PublicWorkflowStep;
use crate::operations::reads::refusals::{refusal_set, READ_REFUSAL_CODES};
use crate::operations::reads::target::{
    check_workflow_definition, task_detail, workflow_detail, ExpectedDefinition, ExpectedForm,
    ExpectedWorkflow,
};
use crate::operations::wire::families::reads::{StepAddress, StepDefinition};
use crate::operations::{
    sealed, CallMode, CallName, CoreOperation, LostReplyRepair, OperationFuture,
};
use crate::refusal::{
    CallField, Failure, NameKind, NamedTarget, RefusalCode, RefusalKind, RunId, SubjectTarget,
    TaskRunId, WorkflowRunId,
};

/// `steps`: one page of the steps of a workflow run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadSteps {
    pub run: WorkflowRunId,
    pub expected: ExpectedDefinition,
    pub form: ExpectedForm,
    pub page: PageAsked,
}

/// `step`: one step of a workflow run, by its address, as a step of
/// `definition` (a task or a child workflow).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadStep {
    pub run: WorkflowRunId,
    pub expected: ExpectedDefinition,
    pub form: ExpectedForm,
    pub step: StepAddress,
    pub definition: StepDefinition,
}

/// The refusals of `steps`.
const STEPS_REFUSALS: &[RefusalCode] = refusal_set![
    READ_REFUSAL_CODES,
    [
        RefusalCode::GraphNotBuiltYet,
        RefusalCode::CountOutOfRange,
        RefusalCode::CursorOfAnotherList,
        RefusalCode::TextFormMalformed,
        RefusalCode::TextFromNewerFormat,
    ]
];

/// The refusals of `step`.
const STEP_REFUSALS: &[RefusalCode] = refusal_set![
    READ_REFUSAL_CODES,
    [
        RefusalCode::StepNotInGraph,
        RefusalCode::StepNotRecordedYet,
        RefusalCode::GraphNotBuiltYet,
        RefusalCode::ValueErased,
        RefusalCode::NodeIdOnDurableFunctionRun,
        RefusalCode::StepOfAnotherDefinition,
        RefusalCode::TextSizeOutOfRange,
        RefusalCode::CountOutOfRange,
    ]
];

async fn read_steps(on: &Connected, op: ReadSteps) -> Result<StepsPage, Failure> {
    let call = CallName::Steps;
    let window = window_of(ListKind::Steps, &op.page)?;
    let ctx = ReadContext::open(on, call)?;
    let expected = ExpectedWorkflow {
        definition: &op.expected,
        form: op.form,
    };
    let located = check_workflow_definition(&ctx, call, op.run, expected).await?;
    let class = located.map(|location| location.retention_class_id);
    let range = StepRange::After {
        after: window.after().unwrap_or(0),
        at_most: window.items_to_read(),
    };
    let (pool, log, run) = (ctx.pool(), ctx.log(), op.run.uuid());
    let read = read_workflow_steps_in_range(pool, log, run, class, range, codec_of(on))
        .await
        .map_err(|error| read_failure(call, error))?;
    match read {
        WorkflowStepsReadOutcome::Found(steps) => {
            let page = page_within(
                ListKind::Steps,
                steps,
                |step| i64::from(step.step_seq),
                window,
            );
            Ok(Page {
                items: page.items.iter().map(PublicWorkflowStep::from).collect(),
                next: page.next,
            })
        }
        WorkflowStepsReadOutcome::GraphNotBuiltYet => Err(Failure::refused(
            RefusalKind::GraphNotBuiltYet,
            "the graph run has not built its shape yet",
        )),
        WorkflowStepsReadOutcome::Absent(reason) => {
            Err(workflow_absent_failure(reason, &op.run.uuid().to_string()))
        }
    }
}

/// Refuses an outcome of a step whose value the key of the run erased.
fn step_value_present(record: &WorkflowStepRecord) -> Result<(), Failure> {
    match &record.outcome {
        Some(WorkflowStepOutcomeRead::Succeeded { value }) => plain_of(value.clone()).map(drop),
        Some(WorkflowStepOutcomeRead::Failed {
            data: Some(data), ..
        }) => plain_of(data.clone()).map(drop),
        Some(WorkflowStepOutcomeRead::SignalConsumed {
            payload: Some(payload),
            ..
        }) => plain_of(payload.clone()).map(drop),
        Some(WorkflowStepOutcomeRead::EndJoinNotMetErased(erased)) => Err(Failure::refused(
            RefusalKind::ValueErased,
            &erased.to_string(),
        )),
        Some(WorkflowStepOutcomeRead::Failed { data: None, .. })
        | Some(WorkflowStepOutcomeRead::SignalConsumed { payload: None, .. })
        | Some(
            WorkflowStepOutcomeRead::SystemFailure { .. }
            | WorkflowStepOutcomeRead::Cancelled { .. }
            | WorkflowStepOutcomeRead::DeadlinePassed { .. }
            | WorkflowStepOutcomeRead::EndJoinNotMet { .. }
            | WorkflowStepOutcomeRead::NodeSkipped { .. }
            | WorkflowStepOutcomeRead::ChildStepReleased { .. },
        )
        | None => Ok(()),
    }
}

/// Checks that the run of the step is a run of the definition that the ref
/// names. A step with no run yet names no definition, so it passes.
async fn check_step_definition(
    on: &Connected,
    ctx: &ReadContext,
    record: &WorkflowStepRecord,
    definition: &NamedTarget,
) -> Result<(), Failure> {
    let expected = ExpectedDefinition::Named(definition.name.clone());
    let wrong_definition = |found: Failure| match found {
        Failure::Refused {
            kind: RefusalKind::RunOfAnotherDefinition { .. },
            detail,
            ..
        } => invalid_call(
            InvalidCallCode::StepOfAnotherDefinition,
            CallField::Step,
            detail.as_str(),
        ),
        other @ (Failure::Refused { .. } | Failure::Defect(_)) => other,
    };
    match (
        record.task_run_id,
        record.child_workflow_run_id,
        definition.kind,
    ) {
        (Some(task), None, NameKind::Task) => {
            task_detail(on, ctx, CallName::Step, TaskRunId::new(task), &expected)
                .await
                .map(drop)
                .map_err(wrong_definition)
        }
        (None, Some(child), NameKind::Workflow) => workflow_detail(
            on,
            ctx,
            CallName::Step,
            WorkflowRunId::new(child),
            // The name decides: a workflow name has one form.
            ExpectedWorkflow {
                definition: &expected,
                form: ExpectedForm::Any,
            },
        )
        .await
        .map(drop)
        .map_err(wrong_definition),
        (None, None, _) => Ok(()),
        (Some(_), Some(_), _)
        | (
            Some(_),
            None,
            NameKind::Workflow | NameKind::Schedule | NameKind::Queue | NameKind::RunLimit,
        )
        | (
            None,
            Some(_),
            NameKind::Task | NameKind::Schedule | NameKind::Queue | NameKind::RunLimit,
        ) => Err(invalid_call(
            InvalidCallCode::StepOfAnotherDefinition,
            CallField::Step,
            "the step is a step of another kind of definition than the ref names",
        )),
    }
}

async fn read_step(on: &Connected, op: ReadStep) -> Result<PublicWorkflowStep, Failure> {
    let call = CallName::Step;
    let ctx = ReadContext::open(on, call)?;
    let expected = ExpectedWorkflow {
        definition: &op.expected,
        form: op.form,
    };
    let located = check_workflow_definition(&ctx, call, op.run, expected).await?;
    let read = read_workflow_step(
        ctx.pool(),
        ctx.log(),
        op.run.uuid(),
        op.step.selector(),
        located.map(|location| location.retention_class_id),
        codec_of(on),
    )
    .await
    .map_err(|error| read_failure(call, error))?;
    match read {
        WorkflowStepReadOutcome::Found(record) => {
            step_value_present(&record)?;
            check_step_definition(on, &ctx, &record, op.definition.target()).await?;
            Ok(PublicWorkflowStep::from(&record))
        }
        WorkflowStepReadOutcome::StepNotRecordedYet => Err(Failure::refused(
            RefusalKind::StepNotRecordedYet,
            "the durable function run has not recorded this step",
        )),
        WorkflowStepReadOutcome::StepNotInGraph => Err(Failure::refused(
            RefusalKind::StepNotInGraph,
            "the graph has no such node",
        )),
        WorkflowStepReadOutcome::NodeIdOnDurableFunctionRun => Err(invalid_call(
            InvalidCallCode::NodeIdOnDurableFunctionRun,
            CallField::Step,
            "a durable function run has no node ids; address the step by its number",
        )),
        WorkflowStepReadOutcome::GraphNotBuiltYet => Err(Failure::refused(
            RefusalKind::GraphNotBuiltYet,
            "the graph run has not built its shape yet",
        )),
        WorkflowStepReadOutcome::Absent(reason) => {
            Err(workflow_absent_failure(reason, &op.run.uuid().to_string()))
        }
    }
}

impl sealed::Sealed for ReadSteps {}

impl CoreOperation for ReadSteps {
    const CALL: CallName = CallName::Steps;
    const REFUSALS: &'static [RefusalCode] = STEPS_REFUSALS;
    type Answer = StepsPage;

    fn target(&self) -> SubjectTarget {
        SubjectTarget::Run(RunId::Workflow(self.run))
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::ReadOnly
    }

    fn apply<'a>(self, on: &'a Connected, _mode: CallMode) -> OperationFuture<'a, StepsPage> {
        Box::pin(until_closed(on, Self::CALL, read_steps(on, self)))
    }
}

impl sealed::Sealed for ReadStep {}

impl CoreOperation for ReadStep {
    const CALL: CallName = CallName::Step;
    const REFUSALS: &'static [RefusalCode] = STEP_REFUSALS;
    type Answer = PublicWorkflowStep;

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
    ) -> OperationFuture<'a, PublicWorkflowStep> {
        Box::pin(until_closed(on, Self::CALL, read_step(on, self)))
    }
}
