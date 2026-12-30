//! The waits of a workflow run: for its end, for a change of its state, and for
//! a published value.
//!
//! The end wait listens to `run_done`; the two change waits listen to
//! `run_change` (the broker waits `wait_workflow_run_end` and
//! `wait_workflow_run_change`). The bounded slice of those waits is the
//! fallback when the subscription is refused or the listener stops.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use crate::operations::reads::answers::{
    Seen, StateChangeAnswer, WorkflowPublishedWaitAnswer, WorkflowWaitAnswer,
};
use crate::operations::reads::context::{
    apply_as_outside_wait, codec_of, invalid_call, listener_of, read_contract_broken, read_failure,
    until_closed, ReadContext,
};
use crate::operations::reads::convert::{plain_of_published, workflow_absent_failure};
use crate::operations::reads::refusals::{refusal_set, READ_REFUSAL_CODES};
use crate::operations::reads::target::{
    check_workflow_definition, workflow_detail, ExpectedDefinition, ExpectedForm, ExpectedWorkflow,
};
use crate::operations::wire::families::reads::MaxWait;
use crate::operations::{CallMode, CallName, CoreOperation, LostReplyRepair, OperationFuture};
use perennial_core_model::catalog::InvalidCallCode;
use perennial_core_model::core::id_texts::ChangeToken;
use perennial_core_model::core::operation_form::sealed;
use perennial_core_model::refusal::{
    CallField, Failure, NameKind, RefusalCode, RefusalKind, RegisteredName, RunId, SubjectTarget,
    WorkflowRunId,
};
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::good_reads::GoodReads;
use perennial_core_store::broker::public_state::{PublicWorkflowRunEnd, PublicWorkflowRunState};
use perennial_core_store::broker::workflow_reads::WorkflowReadOutcome;
use perennial_core_store::broker::workflow_waits::{
    wait_workflow_run_change, wait_workflow_run_end, ChangeAfter, ChangeWaitOutcome,
    ChangeWaitRequest, ChangeWaitedFact, NotedReads, WorkflowWaitOptions, WorkflowWaitOutcome,
};
use perennial_core_store::history::reads::DecodedValue;

/// `wait` for the end of a workflow run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WaitWorkflowRun {
    pub run: WorkflowRunId,
    pub expected: ExpectedDefinition,
    pub form: ExpectedForm,
    pub max_wait: MaxWait,
}

/// `wait_change` with no token: the state of a workflow run now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WaitChange {
    pub run: WorkflowRunId,
    pub expected: ExpectedDefinition,
    pub form: ExpectedForm,
    pub max_wait: MaxWait,
}

/// `wait_change` after a token: the next state of a workflow run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WaitChangeAfter {
    pub run: WorkflowRunId,
    pub expected: ExpectedDefinition,
    pub form: ExpectedForm,
    pub after: ChangeToken,
    pub max_wait: MaxWait,
}

/// `wait_published` of a workflow run with no token: the value `value` if it
/// is published, else the first publish.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WaitWorkflowPublished {
    pub run: WorkflowRunId,
    pub expected: ExpectedDefinition,
    pub form: ExpectedForm,
    pub value: RegisteredName,
    pub max_wait: MaxWait,
}

/// `wait_published` of a workflow run after a token: a newer publish of the
/// value `value`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WaitWorkflowPublishedAfter {
    pub run: WorkflowRunId,
    pub expected: ExpectedDefinition,
    pub form: ExpectedForm,
    pub value: RegisteredName,
    pub after: ChangeToken,
    pub max_wait: MaxWait,
}

/// What one published-value wait of a workflow run asks, with or without a
/// token.
struct PublishedWorkflowWait {
    run: WorkflowRunId,
    expected: ExpectedDefinition,
    form: ExpectedForm,
    value: RegisteredName,
    after: ChangeAfter,
    max_wait: Duration,
}

impl From<WaitWorkflowPublished> for PublishedWorkflowWait {
    fn from(op: WaitWorkflowPublished) -> Self {
        Self {
            run: op.run,
            expected: op.expected,
            form: op.form,
            value: op.value,
            after: ChangeAfter::NotSeenYet,
            max_wait: op.max_wait.get(),
        }
    }
}

impl From<WaitWorkflowPublishedAfter> for PublishedWorkflowWait {
    fn from(op: WaitWorkflowPublishedAfter) -> Self {
        Self {
            run: op.run,
            expected: op.expected,
            form: op.form,
            value: op.value,
            after: ChangeAfter::Token(op.after),
            max_wait: op.max_wait.get(),
        }
    }
}

/// The refusals of `wait` of a workflow run.
const WAIT_REFUSALS: &[RefusalCode] = refusal_set![
    READ_REFUSAL_CODES,
    [RefusalCode::ValueErased, RefusalCode::DurationOutOfRange]
];

/// The refusals of `wait_change` with no token.
const WAIT_CHANGE_REFUSALS: &[RefusalCode] =
    refusal_set![READ_REFUSAL_CODES, [RefusalCode::DurationOutOfRange]];

/// The refusals of `wait_change` after a token.
const WAIT_CHANGE_AFTER_REFUSALS: &[RefusalCode] = refusal_set![
    READ_REFUSAL_CODES,
    [
        RefusalCode::DurationOutOfRange,
        RefusalCode::TokenOfAnotherRun,
        RefusalCode::TextOfAnotherKind,
        RefusalCode::TextFormMalformed,
        RefusalCode::TextFromNewerFormat,
        RefusalCode::TextSizeOutOfRange,
    ]
];

/// The refusals of `wait_published` of a workflow run with no token.
const WAIT_PUBLISHED_REFUSALS: &[RefusalCode] = refusal_set![
    READ_REFUSAL_CODES,
    [
        RefusalCode::ValueErased,
        RefusalCode::DurationOutOfRange,
        RefusalCode::PublishedValueNotDeclared,
    ]
];

/// The refusals of `wait_published` of a workflow run after a token.
const WAIT_PUBLISHED_AFTER_REFUSALS: &[RefusalCode] = refusal_set![
    READ_REFUSAL_CODES,
    [
        RefusalCode::ValueErased,
        RefusalCode::DurationOutOfRange,
        RefusalCode::PublishedValueNotDeclared,
        RefusalCode::TokenOfAnotherRun,
        RefusalCode::TextOfAnotherKind,
        RefusalCode::TextFormMalformed,
        RefusalCode::TextFromNewerFormat,
        RefusalCode::TextSizeOutOfRange,
        RefusalCode::TextOfAnotherDefinition,
    ]
];

/// Refuses an ended run whose value the key of the run erased: the result of a
/// completed run, the error data of a failed one, or an unmet end-join detail.
fn end_value_present(end: &PublicWorkflowRunEnd) -> Result<(), Failure> {
    match end {
        PublicWorkflowRunEnd::Completed {
            value: Some(DecodedValue::Erased(erased)),
            ..
        }
        | PublicWorkflowRunEnd::Failed {
            data: Some(DecodedValue::Erased(erased)),
            ..
        }
        | PublicWorkflowRunEnd::EndJoinNotMetErased { erased, .. } => Err(Failure::refused(
            RefusalKind::ValueErased,
            &erased.to_string(),
        )),
        PublicWorkflowRunEnd::Completed {
            value: Some(DecodedValue::Decoded(_)) | None,
            ..
        }
        | PublicWorkflowRunEnd::Failed {
            data: Some(DecodedValue::Decoded(_)) | None,
            ..
        }
        | PublicWorkflowRunEnd::SystemFailure { .. }
        | PublicWorkflowRunEnd::Cancelled { .. }
        | PublicWorkflowRunEnd::DeadlinePassed { .. }
        | PublicWorkflowRunEnd::EndJoinNotMet { .. } => Ok(()),
    }
}

async fn wait_workflow_run(
    on: &Connected,
    op: WaitWorkflowRun,
    good_reads: GoodReads,
) -> Result<WorkflowWaitAnswer, Failure> {
    let call = CallName::Wait;
    let ctx = ReadContext::open(on, call)?;
    if let ExpectedDefinition::Any = op.expected {
        // The wait compares a name at its first read. A ref with no name is
        // checked by its form before the wait.
        let expected = ExpectedWorkflow {
            definition: &op.expected,
            form: op.form,
        };
        check_workflow_definition(&ctx, call, op.run, expected).await?;
    }
    let options = WorkflowWaitOptions {
        max_wait: Some(op.max_wait.get()),
        expected_workflow_name: match &op.expected {
            ExpectedDefinition::Any => None,
            ExpectedDefinition::Named(name) => Some(name.as_str().to_owned()),
        },
        good_reads,
        ..WorkflowWaitOptions::default()
    };
    let waited = wait_workflow_run_end(
        ctx.pool(),
        listener_of(on),
        ctx.log(),
        op.run.uuid(),
        &options,
        codec_of(on),
    )
    .await
    .map_err(|error| read_failure(call, error))?;
    match waited {
        WorkflowWaitOutcome::Ended(detail) => {
            let state = PublicWorkflowRunState::try_from(detail.as_ref())
                .map_err(|_| read_contract_broken())?;
            let Some(end) = &state.end else {
                return Err(read_contract_broken());
            };
            end_value_present(end)?;
            Ok(WorkflowWaitAnswer::Ended(Box::new(state)))
        }
        WorkflowWaitOutcome::TimedOut { state, .. } => Ok(WorkflowWaitAnswer::TimedOut { state }),
        WorkflowWaitOutcome::Absent { reason, .. } => {
            Err(workflow_absent_failure(reason, &op.run.uuid().to_string()))
        }
        WorkflowWaitOutcome::OfAnotherDefinition { found_name, .. } => Err(op
            .expected
            .failure_of_found(NameKind::Workflow, &found_name)),
    }
}

/// What one change wait asks of the broker wait.
struct ChangeAsked<'a> {
    call: CallName,
    run: WorkflowRunId,
    expected: ExpectedWorkflow<'a>,
    fact: ChangeWaitedFact<'a>,
    after: ChangeAfter,
    max_wait: Duration,
    good_reads: &'a GoodReads,
}

/// Runs the broker change wait and refuses what is not an answer: an absent
/// run, a token that does not fit the wait.
async fn change_wait(
    on: &Connected,
    ctx: &ReadContext,
    asked: &ChangeAsked<'_>,
) -> Result<ChangeWaitOutcome, Failure> {
    match asked.expected.definition {
        ExpectedDefinition::Named(_) => {
            workflow_detail(on, ctx, asked.call, asked.run, asked.expected).await?;
        }
        ExpectedDefinition::Any => {
            check_workflow_definition(ctx, asked.call, asked.run, asked.expected).await?;
        }
    }
    let request = ChangeWaitRequest {
        workflow_run_id: asked.run.uuid(),
        fact: asked.fact,
        after: asked.after,
        max_wait: Some(asked.max_wait),
        repoll_slice: ChangeWaitRequest::DEFAULT_REPOLL_SLICE,
        good_reads: NotedReads::In(asked.good_reads),
    };
    let waited = wait_workflow_run_change(
        ctx.pool(),
        listener_of(on),
        ctx.log(),
        &request,
        codec_of(on),
    )
    .await
    .map_err(|error| read_failure(asked.call, error))?;
    match waited {
        ChangeWaitOutcome::TokenOfAnotherRun { .. } => Err(Failure::refused(
            RefusalKind::TokenOfAnotherRun,
            "the token belongs to another run than the wait",
        )),
        ChangeWaitOutcome::TokenOfAnotherFact { .. } => Err(invalid_call(
            InvalidCallCode::TextOfAnotherKind,
            CallField::After,
            "the token was made by the other kind of wait",
        )),
        ChangeWaitOutcome::TokenOfAnotherValue { .. } => Err(invalid_call(
            InvalidCallCode::TextOfAnotherDefinition,
            CallField::After,
            "the token belongs to another published value than the wait",
        )),
        ChangeWaitOutcome::Absent { reason, .. } => Err(workflow_absent_failure(
            reason,
            &asked.run.uuid().to_string(),
        )),
        answered @ (ChangeWaitOutcome::StateChanged { .. }
        | ChangeWaitOutcome::PublishedValue { .. }
        | ChangeWaitOutcome::NoMoreValues { .. }
        | ChangeWaitOutcome::TimedOut { .. }) => Ok(answered),
    }
}

/// The answer of a state change wait that was given `after`. The detail of the
/// run is read after the wake, and the run can have changed again since. So
/// the state, the token and the skipped count are of that one read: a next
/// wait with the token never gives the same state change again.
pub(crate) async fn state_answer(
    on: &Connected,
    ctx: &ReadContext,
    call: CallName,
    (run, after): (WorkflowRunId, ChangeAfter),
    waited: ChangeWaitOutcome,
) -> Result<StateChangeAnswer, Failure> {
    match waited {
        ChangeWaitOutcome::StateChanged { .. } => {
            let expected = ExpectedWorkflow {
                definition: &ExpectedDefinition::Any,
                form: ExpectedForm::Any,
            };
            let detail = workflow_detail(on, ctx, call, run, expected).await?;
            let state =
                PublicWorkflowRunState::try_from(&detail).map_err(|_| read_contract_broken())?;
            let seen = detail.state_change_seq;
            Ok(StateChangeAnswer::Changed(Seen {
                value: Box::new(state),
                token: ChangeToken::of_state_change_seq(run.uuid(), seen),
                skipped: after.skipped_before(seen),
            }))
        }
        ChangeWaitOutcome::TimedOut { state, .. } => Ok(StateChangeAnswer::TimedOut { state }),
        ChangeWaitOutcome::PublishedValue { .. }
        | ChangeWaitOutcome::NoMoreValues { .. }
        | ChangeWaitOutcome::TokenOfAnotherRun { .. }
        | ChangeWaitOutcome::TokenOfAnotherFact { .. }
        | ChangeWaitOutcome::TokenOfAnotherValue { .. }
        | ChangeWaitOutcome::Absent { .. } => Err(read_contract_broken()),
    }
}

async fn wait_change(
    on: &Connected,
    op: WaitChange,
    good_reads: GoodReads,
) -> Result<StateChangeAnswer, Failure> {
    let call = CallName::WaitChange;
    let ctx = ReadContext::open(on, call)?;
    let after = ChangeAfter::NotSeenYet;
    let asked = ChangeAsked {
        call,
        run: op.run,
        expected: ExpectedWorkflow {
            definition: &op.expected,
            form: op.form,
        },
        fact: ChangeWaitedFact::State,
        after,
        max_wait: op.max_wait.get(),
        good_reads: &good_reads,
    };
    let waited = change_wait(on, &ctx, &asked).await?;
    state_answer(on, &ctx, call, (op.run, after), waited).await
}

async fn wait_change_after(
    on: &Connected,
    op: WaitChangeAfter,
    good_reads: GoodReads,
) -> Result<StateChangeAnswer, Failure> {
    let call = CallName::WaitChange;
    let ctx = ReadContext::open(on, call)?;
    let after = ChangeAfter::Token(op.after);
    let asked = ChangeAsked {
        call,
        run: op.run,
        expected: ExpectedWorkflow {
            definition: &op.expected,
            form: op.form,
        },
        fact: ChangeWaitedFact::State,
        after,
        max_wait: op.max_wait.get(),
        good_reads: &good_reads,
    };
    let waited = change_wait(on, &ctx, &asked).await?;
    state_answer(on, &ctx, call, (op.run, after), waited).await
}

async fn wait_workflow_published(
    on: &Connected,
    op: PublishedWorkflowWait,
    good_reads: GoodReads,
) -> Result<WorkflowPublishedWaitAnswer, Failure> {
    let call = CallName::WaitPublished;
    let ctx = ReadContext::open(on, call)?;
    let asked = ChangeAsked {
        call,
        run: op.run,
        expected: ExpectedWorkflow {
            definition: &op.expected,
            form: op.form,
        },
        fact: ChangeWaitedFact::PublishedValue {
            value_name: op.value.as_str(),
        },
        after: op.after,
        max_wait: op.max_wait,
        good_reads: &good_reads,
    };
    match change_wait(on, &ctx, &asked).await? {
        ChangeWaitOutcome::PublishedValue {
            value,
            token,
            skipped,
        } => Ok(WorkflowPublishedWaitAnswer::Published(Seen {
            value: plain_of_published(value)?,
            token,
            skipped,
        })),
        ChangeWaitOutcome::NoMoreValues { end, .. } => {
            Ok(WorkflowPublishedWaitAnswer::NoMoreValues { end })
        }
        ChangeWaitOutcome::TimedOut { state, .. } => {
            Ok(WorkflowPublishedWaitAnswer::TimedOut { state })
        }
        ChangeWaitOutcome::StateChanged { .. }
        | ChangeWaitOutcome::TokenOfAnotherRun { .. }
        | ChangeWaitOutcome::TokenOfAnotherFact { .. }
        | ChangeWaitOutcome::TokenOfAnotherValue { .. }
        | ChangeWaitOutcome::Absent { .. } => Err(read_contract_broken()),
    }
}

impl perennial_core_model::core::operation_form::sealed::Sealed for WaitWorkflowRun {}

impl CoreOperation for WaitWorkflowRun {
    const CALL: CallName = CallName::Wait;
    const REFUSALS: &'static [RefusalCode] = WAIT_REFUSALS;
    type Answer = WorkflowWaitAnswer;

    fn target(&self) -> SubjectTarget {
        SubjectTarget::Run(RunId::Workflow(self.run))
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::ReadOnly
    }

    apply_as_outside_wait!(wait_workflow_run);
}

impl perennial_core_model::core::operation_form::sealed::Sealed for WaitChange {}

impl CoreOperation for WaitChange {
    const CALL: CallName = CallName::WaitChange;
    const REFUSALS: &'static [RefusalCode] = WAIT_CHANGE_REFUSALS;
    type Answer = StateChangeAnswer;

    fn target(&self) -> SubjectTarget {
        SubjectTarget::Run(RunId::Workflow(self.run))
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::ReadOnly
    }

    apply_as_outside_wait!(wait_change);
}

impl perennial_core_model::core::operation_form::sealed::Sealed for WaitChangeAfter {}

impl CoreOperation for WaitChangeAfter {
    const CALL: CallName = CallName::WaitChange;
    const REFUSALS: &'static [RefusalCode] = WAIT_CHANGE_AFTER_REFUSALS;
    type Answer = StateChangeAnswer;

    fn target(&self) -> SubjectTarget {
        SubjectTarget::Run(RunId::Workflow(self.run))
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::ReadOnly
    }

    apply_as_outside_wait!(wait_change_after);
}

impl perennial_core_model::core::operation_form::sealed::Sealed for WaitWorkflowPublished {}

impl CoreOperation for WaitWorkflowPublished {
    const CALL: CallName = CallName::WaitPublished;
    const REFUSALS: &'static [RefusalCode] = WAIT_PUBLISHED_REFUSALS;
    type Answer = WorkflowPublishedWaitAnswer;

    fn target(&self) -> SubjectTarget {
        SubjectTarget::Run(RunId::Workflow(self.run))
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::ReadOnly
    }

    apply_as_outside_wait!(wait_workflow_published);
}

impl perennial_core_model::core::operation_form::sealed::Sealed for WaitWorkflowPublishedAfter {}

impl CoreOperation for WaitWorkflowPublishedAfter {
    const CALL: CallName = CallName::WaitPublished;
    const REFUSALS: &'static [RefusalCode] = WAIT_PUBLISHED_AFTER_REFUSALS;
    type Answer = WorkflowPublishedWaitAnswer;

    fn target(&self) -> SubjectTarget {
        SubjectTarget::Run(RunId::Workflow(self.run))
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::ReadOnly
    }

    apply_as_outside_wait!(wait_workflow_published);
}
