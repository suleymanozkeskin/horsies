//! `steps` and `step`: the steps of a workflow run.
//!
//! `steps` lists the steps in step order, one page at a time. The core reads the
//! steps of the page, and one more, in one snapshot: the cost of one page does not
//! grow with the steps of the run.
//! `step` reads one step and checks that it is a step of the definition that
//! the call names: the task or the workflow that the step runs, or the signal
//! that a signal wait node waits for. Each other step is a step of no
//! definition: its value is of another type than the caller reads.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::operations::reads::answers::{Page, StepsPage};
use crate::operations::reads::context::{
    codec_of, invalid_call, read_failure, until_closed, ReadContext,
};
use crate::operations::reads::convert::{plain_of, workflow_absent_failure};
use crate::operations::reads::paging::{page_within, window_of, ListKind, PageAsked};
use crate::operations::reads::refusals::{refusal_set, READ_REFUSAL_CODES};
use crate::operations::reads::target::{
    check_workflow_definition, task_detail, workflow_detail, ExpectedDefinition, ExpectedForm,
    ExpectedWorkflow,
};
use crate::operations::wire::families::reads::{StepAddress, StepDefinition};
use crate::operations::{CallMode, CallName, CoreOperation, LostReplyRepair, OperationFuture};
use perennial_core_model::catalog::InvalidCallCode;
use perennial_core_model::core::operation_form::sealed;
use perennial_core_model::refusal::{
    CallField, Failure, RefusalCode, RefusalKind, RegisteredName, RunId, SubjectTarget, TaskRunId,
    WorkflowRunId,
};
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::public_state::PublicWorkflowStep;
use perennial_core_store::broker::wire_forms::reads_codes::step_kind_text;
use perennial_core_store::broker::workflow_reads::{
    read_workflow_step, read_workflow_steps_in_range, RemovedTaskRunEnd, RowRemover,
    StepDefinitionRead, StepFailureCode, StepRange, StepSelector, WorkflowStepOutcomeRead,
    WorkflowStepReadOutcome, WorkflowStepRecord, WorkflowStepState, WorkflowStepsReadOutcome,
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
/// `definition` (a task, a child workflow, or the signal of a signal wait
/// node).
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
            let items = page
                .items
                .iter()
                .map(|step| known_step(step, PublicWorkflowStep::listed(step)))
                .collect::<Result<_, _>>()?;
            Ok(Page {
                items,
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

/// `public`, the public form of `step`, as the call answers it. Pure.
///
/// Errors: `RUN_DROPPED_BY_RETENTION` or `RUN_DROPPED_OUTSIDE_RETENTION`, naming the task
/// run, for a step whose value or whose cancel cause was removed with the end of its task
/// run.
fn known_step(
    step: &WorkflowStepRecord,
    public: Result<PublicWorkflowStep, RemovedTaskRunEnd>,
) -> Result<PublicWorkflowStep, Failure> {
    public.map_err(|end| {
        let (kind, remover) = match end.remover {
            RowRemover::Retention => (RefusalKind::RunDroppedByRetention, "retention"),
            RowRemover::OutsideRetention => (
                RefusalKind::RunDroppedOutsideRetention,
                "something other than retention",
            ),
        };
        let lost = match step.state {
            WorkflowStepState::Cancelled => "the cause of the cancelled step",
            WorkflowStepState::Failed => "the error of the failed step",
            WorkflowStepState::Succeeded
            | WorkflowStepState::Pending
            | WorkflowStepState::Ready
            | WorkflowStepState::Started
            | WorkflowStepState::Skipped
            | WorkflowStepState::KeptRunning => "the value of the step",
        };
        let detail = format!(
            "{lost} {} is not known: {remover} removed the end of its task run {}",
            step.step_seq, end.task_run_id
        );
        Failure::refused(kind, &detail)
    })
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
            | WorkflowStepOutcomeRead::WorkEndRemoved(_)
            | WorkflowStepOutcomeRead::EndJoinNotMet { .. }
            | WorkflowStepOutcomeRead::NodeSkipped { .. }
            | WorkflowStepOutcomeRead::ChildStepKeptRunning { .. },
        )
        | None => Ok(()),
    }
}

/// The refusal of a step that is no step of the definition that the call
/// names. Pure.
fn step_of_another_definition(detail: &str) -> Failure {
    invalid_call(
        InvalidCallCode::StepOfAnotherDefinition,
        CallField::Step,
        detail,
    )
}

/// `failure` of the read of the run of a step, as a failure of the read of the
/// step: a run of another definition is a step of another definition. Pure.
fn failure_of_the_run(failure: Failure) -> Failure {
    match failure {
        Failure::Refused {
            kind: RefusalKind::RunOfAnotherDefinition { .. },
            detail,
            ..
        } => step_of_another_definition(detail.as_str()),
        other @ (Failure::Refused { .. } | Failure::Defect(_)) => other,
    }
}

/// Checks that the step is a step of the definition that the call names.
///
/// The node of a graph run names its definition, also before the node runs. A
/// step of a durable function that runs work is checked by the name of its
/// run. A step whose work never started (its run limit or its depth refused
/// it) has no run: only the kind of its definition is checked, and it has no
/// value.
///
/// Errors: `STEP_OF_ANOTHER_DEFINITION`; the failure of the read of the run.
async fn check_step_definition(
    on: &Connected,
    ctx: &ReadContext,
    record: &WorkflowStepRecord,
    named: &StepDefinition,
) -> Result<(), Failure> {
    match (&record.definition, named) {
        (StepDefinitionRead::TaskNode { task: found }, StepDefinition::Task(name))
        | (StepDefinitionRead::WorkflowNode { workflow: found }, StepDefinition::Workflow(name))
        | (StepDefinitionRead::SignalNode { signal: found }, StepDefinition::Signal(name)) => {
            node_definition_is(found, name)
        }
        (StepDefinitionRead::TaskStep, StepDefinition::Task(name)) => {
            let Some(run) = record.task_run_id else {
                return Ok(());
            };
            let expected = ExpectedDefinition::Named(name.clone());
            task_detail(on, ctx, CallName::Step, TaskRunId::new(run), &expected)
                .await
                .map(drop)
                .map_err(failure_of_the_run)
        }
        (StepDefinitionRead::WorkflowStep, StepDefinition::Workflow(name)) => {
            let Some(run) = record.child_workflow_run_id else {
                return Ok(());
            };
            let expected = ExpectedDefinition::Named(name.clone());
            let expected = ExpectedWorkflow {
                definition: &expected,
                // The name decides: a workflow name has one form.
                form: ExpectedForm::Any,
            };
            workflow_detail(on, ctx, CallName::Step, WorkflowRunId::new(run), expected)
                .await
                .map(drop)
                .map_err(failure_of_the_run)
        }
        (StepDefinitionRead::NoDefinition, _) => Err(step_with_no_definition(record)),
        (
            StepDefinitionRead::TaskNode { .. } | StepDefinitionRead::TaskStep,
            StepDefinition::Workflow(_) | StepDefinition::Signal(_),
        )
        | (
            StepDefinitionRead::WorkflowNode { .. } | StepDefinitionRead::WorkflowStep,
            StepDefinition::Task(_) | StepDefinition::Signal(_),
        )
        | (
            StepDefinitionRead::SignalNode { .. },
            StepDefinition::Task(_) | StepDefinition::Workflow(_),
        ) => Err(step_of_another_definition(
            "the step is a step of another kind of definition than the call names",
        )),
    }
}

/// The refusal of a step that runs no task and no workflow and waits for no
/// signal. Its text names the kind of the step, the code of its failure when it
/// failed (no typed read gives that code), and the call that gives its facts
/// and its run. Pure.
fn step_with_no_definition(record: &WorkflowStepRecord) -> Failure {
    let kind = step_kind_text(record.kind);
    let code = match &record.outcome {
        Some(WorkflowStepOutcomeRead::Failed { code, .. }) => Some(code.as_str()),
        Some(WorkflowStepOutcomeRead::SystemFailure { code, .. }) => Some(match code {
            StepFailureCode::BuiltIn(code) => code.as_str(),
            StepFailureCode::Workflow(cause) => cause.as_str(),
        }),
        Some(
            WorkflowStepOutcomeRead::Succeeded { .. }
            | WorkflowStepOutcomeRead::SignalConsumed { .. }
            | WorkflowStepOutcomeRead::Cancelled { .. }
            | WorkflowStepOutcomeRead::DeadlinePassed { .. }
            | WorkflowStepOutcomeRead::WorkEndRemoved(_)
            | WorkflowStepOutcomeRead::EndJoinNotMet { .. }
            | WorkflowStepOutcomeRead::EndJoinNotMetErased(_)
            | WorkflowStepOutcomeRead::NodeSkipped { .. }
            | WorkflowStepOutcomeRead::ChildStepKeptRunning { .. },
        )
        | None => None,
    };
    let failed = match code {
        Some(code) => format!("; it failed with {code}"),
        None => String::new(),
    };
    let elsewhere = match record.task_run_id.or(record.target_workflow_run_id) {
        Some(_) => "read the run of this step from `app.steps`",
        None => "read the facts of this step from `app.steps`",
    };
    step_of_another_definition(&format!(
        "the step is a {kind} and runs no task and no workflow{failed}; {elsewhere}"
    ))
}

/// Checks that `found`, the task, the workflow or the signal of the node of a
/// graph, is the one that the call names. Pure.
///
/// Errors: `STEP_OF_ANOTHER_DEFINITION` with both names.
fn node_definition_is(found: &str, named: &RegisteredName) -> Result<(), Failure> {
    match found == named.as_str() {
        true => Ok(()),
        false => Err(step_of_another_definition(&format!(
            "the definition of the node is {found:?}, and the call names {:?}",
            named.as_str()
        ))),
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
            check_step_definition(on, &ctx, &record, &op.definition).await?;
            step_value_present(&record)?;
            known_step(&record, PublicWorkflowStep::try_from(&record))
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

impl perennial_core_model::core::operation_form::sealed::Sealed for ReadSteps {}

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

impl perennial_core_model::core::operation_form::sealed::Sealed for ReadStep {}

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
