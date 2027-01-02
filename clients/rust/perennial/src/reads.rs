//! The reads and the waits of the shared: state, input, published values, the waits, attempts, steps, end hooks,
//! history and the run of a key. Each call builds its request, runs it through the [`Link`](crate::link::Link) and
//! maps the answer and the refusal to the v10 types. A read of a task run takes `(shared, id, name, ..)`: the id of the
//! run and the name of its definition (empty for a ref made by `of_id`). A read of a workflow run takes what its ref
//! names ([`NamedWorkflow`]) in place of the name. A value that does not read as its type is the reason `DeployError`
//! with `RUN_VALUE_UNREADABLE`; a refusal that a reason set does not list is a defect of the core.

use std::time::Duration;

use perennial_core::operations::reads::public_state::PublicWorkflowStep;
use perennial_core::operations::reads::{
    ExpectedDefinition, PublishedRead, ReadAttempts, ReadHistory, ReadRunEndHooks, ReadStep,
    ReadStepEndHooks, ReadSteps, ReadTaskInput, ReadTaskPublished, ReadTaskState,
    ReadWorkflowDefinition, ReadWorkflowInput, ReadWorkflowPublished, ReadWorkflowState,
    StateChangeAnswer, TaskPublishedWaitAnswer, TaskWaitAnswer, WaitChange, WaitChangeAfter,
    WaitOutput, WaitReply, WaitTaskPublished, WaitTaskPublishedAfter, WaitTaskRun,
    WaitWorkflowPublished, WaitWorkflowPublishedAfter, WaitWorkflowRun,
    WorkflowPublishedWaitAnswer, WorkflowWaitAnswer,
};
use serde::de::DeserializeOwned;

use crate::calls::reason_of_invalid;
use crate::client::PageRequest;
use crate::client_shared::ClientShared;
use crate::code_sets::*;
use crate::definitions::{DefinitionRef, NoError, PublishedValue, Value};
use crate::error_codec::EndReasonWire;
use crate::json_values::value_of_json;
use crate::link::CallRunner;
use crate::outcomes::*;
use crate::reasons::*;
use crate::refusal_map::{AnyRefusal, FromAnyRefusal, from_any, refusal_of};
use crate::run_ops::{
    IntoStepAddress, NamedWorkflow, StepAddress, StepReadFailure, StoredError, StoredErrorUnread,
};
use crate::runs::*;
use crate::state_map::*;
use crate::wire;

// ---------------------------------------------------------------------------------------------------------------------
// Shared pieces
// ---------------------------------------------------------------------------------------------------------------------

/// The definition that a ref names for the run of the call `call`: none for a ref made from the id alone.
pub(crate) fn expected_for(call: CallName, name: &str) -> Result<ExpectedDefinition, InvalidCall> {
    match name.is_empty() {
        true => Ok(ExpectedDefinition::Any),
        false => Ok(ExpectedDefinition::Named(wire::registered_name(
            call, "run", name,
        )?)),
    }
}

/// The stored value of `run` as the type `V`.
///
/// Errors: `DeployError` with `RUN_VALUE_UNREADABLE` when the stored value does not read as `V`: another version of
/// the definition wrote it. Pure.
pub(crate) fn decoded<V: DeserializeOwned, N: FromAnyRefusal>(
    call: CallName,
    run: RunId,
    bytes: &[u8],
) -> Result<V, N> {
    value_of_json::<V>(bytes).map_err(|cause| {
        value_unreadable(
            call,
            run,
            format!("the stored value does not read as its type: {cause}"),
        )
    })
}

/// The reason `DeployError` with `RUN_VALUE_UNREADABLE` for a stored value of `run`.
fn value_unreadable<N: FromAnyRefusal>(call: CallName, run: RunId, detail: String) -> N {
    from_any(AnyRefusal::DeployError(DeployError {
        code: DeployCode::RunValueUnreadable,
        subject: ReasonSubject {
            call,
            target: Some(ReasonTarget::Run(run)),
        },
        detail,
    }))
}

fn value_erased(call: CallName, run: RunId, detail: &str) -> ValueErased {
    ValueErased {
        subject: ReasonSubject {
            call,
            target: Some(ReasonTarget::Run(run)),
        },
        detail: detail.to_owned(),
    }
}

const KEY_DESTROYED: &str = "the key of the value was destroyed";

fn core_change_token(
    call: CallName,
    after: &ChangeToken,
) -> Result<perennial_core::operations::reads::ChangeToken, InvalidCall> {
    perennial_core::operations::reads::ChangeToken::from_bytes(&after.to_core().0).map_err(
        |cause| {
            wire::invalid_call(
                call,
                InvalidCallCode::TextFormMalformed,
                "after",
                cause.to_string(),
            )
        },
    )
}

fn change_token_of(token: perennial_core::operations::reads::ChangeToken) -> ChangeToken {
    ChangeToken::of_core(perennial_core::text_forms::ChangeTokenText(
        token.to_bytes().to_vec(),
    ))
}

/// The page that a list call asks for, checked against the bounds of the wire.
pub(crate) fn page_asked_of(
    call: CallName,
    page: &PageRequest,
) -> Result<perennial_core::operations::reads::PageAsked, InvalidCall> {
    let size =
        perennial_core::operations::wire::families::reads::PageSize::new(page.size() as usize)
            .map_err(|refused| {
                wire::invalid_call(
                    call,
                    crate::link::invalid_call_code_of_core(refused.invalid_call()),
                    "page.size",
                    refused.to_string(),
                )
            })?;
    let after = page.after_cursor().map(|cursor| cursor.to_text_form());
    Ok(perennial_core::operations::reads::PageAsked { size, after })
}

fn step_address_of(
    call: CallName,
    address: StepAddress,
) -> Result<perennial_core::operations::wire::families::reads::StepAddress, InvalidCall> {
    match address {
        StepAddress::Node(node) => {
            perennial_core::operations::wire::families::reads::StepAddress::node(node).map_err(
                |refused| {
                    wire::invalid_call(
                        call,
                        crate::link::invalid_call_code_of_core(refused.invalid_call()),
                        "step",
                        refused.to_string(),
                    )
                },
            )
        }
        StepAddress::Number(number) => {
            let seq = i32::try_from(number).map_err(|_| {
                wire::invalid_call(
                    call,
                    InvalidCallCode::CountOutOfRange,
                    "step",
                    format!("step number {number} exceeds i32::MAX"),
                )
            })?;
            if seq < 1 {
                return Err(wire::invalid_call(
                    call,
                    InvalidCallCode::CountOutOfRange,
                    "step",
                    "step number must be 1 or above",
                ));
            }
            Ok(perennial_core::operations::wire::families::reads::StepAddress::number(seq))
        }
    }
}

/// Runs a check that gives a request, or answers the refusal of the call with its own reason set.
macro_rules! checked {
    ($result:expr, $reasons:ty) => {
        match $result {
            Ok(value) => value,
            Err(invalid) => return Err(reason_of_invalid::<$reasons>(invalid).into()),
        }
    };
}

// ---------------------------------------------------------------------------------------------------------------------
// wait
// ---------------------------------------------------------------------------------------------------------------------

fn wait_error_of<E, N>(refusal: perennial_core::refusal::Refusal) -> WaitError<E, N> {
    WaitError::NotRead(refusal_of::<WaitReadReason>(refusal))
}

/// The reason of a wait whose stored end does not read as the types of the ref.
fn unread_end<E, N>(
    call: CallName,
    run: RunId,
    code: RunWaitDeploy,
    detail: String,
) -> WaitError<E, N> {
    WaitError::NotRead(WaitReadReason::DeployError(DeployError {
        code,
        subject: ReasonSubject {
            call,
            target: Some(ReasonTarget::Run(run)),
        },
        detail,
    }))
}

/// The detail of `RUN_ERROR_CODE_UNKNOWN`: it names the stored code.
fn error_code_unknown(code: &str) -> String {
    format!("the error type does not declare the stored error code `{code}`")
}

fn end_to_answer<T, E, N: EndReasonWire, S>(
    call: CallName,
    run: RunId,
    end: EndRead<'_>,
    read_error: fn(&str, &str) -> Result<E, StoredErrorUnread>,
) -> Result<WaitAnswer<T, S>, WaitError<E, N>>
where
    T: DeserializeOwned,
{
    match end_result_of::<T, E, N>(call, end, value_of_json::<T>, read_error) {
        EndResult::Outcome(Ok(value)) => Ok(WaitAnswer::Completed(value)),
        EndResult::Outcome(Err(StepError::Failed(error))) => Err(WaitError::Failed(error)),
        EndResult::Outcome(Err(StepError::NotCompleted(not_completed))) => {
            Err(WaitError::NotCompleted(not_completed))
        }
        EndResult::Erased => Err(WaitError::NotRead(WaitReadReason::ValueErased(
            value_erased(call, run, KEY_DESTROYED),
        ))),
        EndResult::Unreadable(detail) => Err(unread_end(
            call,
            run,
            RunWaitDeploy::RunValueUnreadable,
            detail,
        )),
        EndResult::UnknownErrorCode(code) => Err(unread_end(
            call,
            run,
            RunWaitDeploy::RunErrorCodeUnknown,
            error_code_unknown(&code),
        )),
        EndResult::OutsideReasons(cause) => crate::link::defect("wait".to_owned(), cause),
    }
}

/// `Client::wait` of a task run.
pub(crate) async fn wait_task<T: DeserializeOwned, E: StoredError>(
    shared: &ClientShared,
    id: &TaskRunId,
    name: &str,
    max_wait: Duration,
) -> Result<WaitAnswer<T, TaskRunStateCode>, WaitError<E, TaskRunEndReason>> {
    let call = CallName::Wait;
    let invalid =
        |invalid: InvalidCall| WaitError::NotRead(reason_of_invalid::<WaitReadReason>(invalid));
    let expected = expected_for(call, name).map_err(invalid)?;
    let max_wait = wire::max_wait(call, max_wait).map_err(invalid)?;
    match shared
        .link
        .run::<WaitTaskRun>(WaitTaskRun {
            run: id.to_core(),
            expected,
            max_wait,
        })
        .await
    {
        Ok(TaskWaitAnswer::TimedOut { last_state }) => Ok(WaitAnswer::StillOpen(StillOpen {
            state: crate::mirror::task_run_state_code_of_core(last_state),
        })),
        Ok(TaskWaitAnswer::Ended(end)) => end_to_answer(
            call,
            RunId::Task(id.clone()),
            task_end_read(*end),
            E::read_stored,
        ),
        Err(refusal) => Err(wait_error_of(refusal)),
    }
}

/// `Client::wait` of a workflow run, with the end reasons `N` of its kind.
pub(crate) async fn wait_workflow<T: DeserializeOwned, E: StoredError, N: EndReasonWire>(
    shared: &ClientShared,
    id: &WorkflowRunId,
    named: NamedWorkflow<'_>,
    max_wait: Duration,
) -> Result<WaitAnswer<T, WorkflowRunStateCode>, WaitError<E, N>> {
    let call = CallName::Wait;
    let invalid =
        |invalid: InvalidCall| WaitError::NotRead(reason_of_invalid::<WaitReadReason>(invalid));
    let expected = expected_for(call, named.name).map_err(invalid)?;
    let max_wait = wire::max_wait(call, max_wait).map_err(invalid)?;
    match shared
        .link
        .run::<WaitWorkflowRun>(WaitWorkflowRun {
            run: id.to_core(),
            expected,
            form: named.form,
            max_wait,
        })
        .await
    {
        Ok(WorkflowWaitAnswer::TimedOut { state }) => Ok(WaitAnswer::StillOpen(StillOpen {
            state: crate::mirror::workflow_run_state_code_of_core(state),
        })),
        Ok(WorkflowWaitAnswer::Ended(state)) => match state.end {
            Some(end) => end_to_answer(
                call,
                RunId::Workflow(id.clone()),
                workflow_end_read(end),
                E::read_stored,
            ),
            None => crate::link::defect(
                "wait".to_owned(),
                "WaitWorkflowRun answered Ended with no end record".to_owned(),
            ),
        },
        Err(refusal) => Err(wait_error_of(refusal)),
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// state, input
// ---------------------------------------------------------------------------------------------------------------------

/// `Client::state` of a task run.
pub(crate) async fn state_task(
    runner: &CallRunner,
    id: &TaskRunId,
    name: &str,
) -> Result<TaskRunFacts, ReadReason> {
    let expected = checked!(expected_for(CallName::State, name), ReadReason);
    match runner
        .run::<ReadTaskState>(ReadTaskState {
            run: id.to_core(),
            expected,
        })
        .await
    {
        Ok(state) => Ok(task_run_state_of(&state)),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

/// `Client::state` of a workflow run.
pub(crate) async fn state_workflow(
    runner: &CallRunner,
    id: &WorkflowRunId,
    named: NamedWorkflow<'_>,
) -> Result<WorkflowRunFacts, ReadReason> {
    let expected = checked!(expected_for(CallName::State, named.name), ReadReason);
    match runner
        .run::<ReadWorkflowState>(ReadWorkflowState {
            run: id.to_core(),
            expected,
            form: named.form,
        })
        .await
    {
        Ok(state) => Ok(workflow_run_state_of(&state)),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

/// `Client::input` of a task run.
pub(crate) async fn input_task<In: DeserializeOwned>(
    shared: &ClientShared,
    id: &TaskRunId,
    name: &str,
) -> Result<In, InputReadReason> {
    let expected = checked!(expected_for(CallName::Input, name), InputReadReason);
    match shared
        .link
        .run::<ReadTaskInput>(ReadTaskInput {
            run: id.to_core(),
            expected,
        })
        .await
    {
        Ok(value) => decoded(CallName::Input, RunId::Task(id.clone()), value.as_bytes()),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

/// `Client::input` of a workflow run.
pub(crate) async fn input_workflow<In: DeserializeOwned>(
    shared: &ClientShared,
    id: &WorkflowRunId,
    named: NamedWorkflow<'_>,
) -> Result<In, InputReadReason> {
    let expected = checked!(expected_for(CallName::Input, named.name), InputReadReason);
    match shared
        .link
        .run::<ReadWorkflowInput>(ReadWorkflowInput {
            run: id.to_core(),
            expected,
            form: named.form,
        })
        .await
    {
        Ok(value) => decoded(
            CallName::Input,
            RunId::Workflow(id.clone()),
            value.as_bytes(),
        ),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// published values
// ---------------------------------------------------------------------------------------------------------------------

fn published_answer<V: Value>(
    run: RunId,
    read: PublishedRead,
) -> Result<PublishedReadAnswer<V>, PublishedReadReason> {
    match read {
        PublishedRead::Published(fact) => decoded(CallName::Published, run, fact.value.as_bytes())
            .map(PublishedReadAnswer::Published),
        PublishedRead::NotPublishedYet => Ok(PublishedReadAnswer::NotPublishedYet),
    }
}

/// `Client::published` of a task run.
pub(crate) async fn published_task<V: Value>(
    runner: &CallRunner,
    id: &TaskRunId,
    name: &str,
    value: PublishedValue<V>,
) -> Result<PublishedReadAnswer<V>, PublishedReadReason> {
    let call = CallName::Published;
    let expected = checked!(expected_for(call, name), PublishedReadReason);
    let value_name = checked!(
        wire::registered_name(call, "value", value.name()),
        PublishedReadReason
    );
    match runner
        .run::<ReadTaskPublished>(ReadTaskPublished {
            run: id.to_core(),
            expected,
            value: value_name,
        })
        .await
    {
        Ok(read) => published_answer(RunId::Task(id.clone()), read),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

/// `Client::published` of a workflow run.
pub(crate) async fn published_workflow<V: Value>(
    runner: &CallRunner,
    id: &WorkflowRunId,
    named: NamedWorkflow<'_>,
    value: PublishedValue<V>,
) -> Result<PublishedReadAnswer<V>, PublishedReadReason> {
    let call = CallName::Published;
    let expected = checked!(expected_for(call, named.name), PublishedReadReason);
    let value_name = checked!(
        wire::registered_name(call, "value", value.name()),
        PublishedReadReason
    );
    match runner
        .run::<ReadWorkflowPublished>(ReadWorkflowPublished {
            run: id.to_core(),
            expected,
            form: named.form,
            value: value_name,
        })
        .await
    {
        Ok(read) => published_answer(RunId::Workflow(id.clone()), read),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

fn seen_value<V: Value, S, N: FromAnyRefusal>(
    run: RunId,
    seen: perennial_core::operations::reads::Seen<perennial_core::operations::reads::PlainValue>,
) -> Result<PublishedWaitAnswer<V, S>, N> {
    let value = decoded::<V, N>(CallName::WaitPublished, run, seen.value.as_bytes())?;
    Ok(PublishedWaitAnswer::Seen(Seen {
        value,
        token: change_token_of(seen.token),
        skipped: seen.skipped,
    }))
}

/// `Client::wait_published` of a task run.
pub(crate) async fn wait_published_task<V: Value>(
    shared: &ClientShared,
    id: &TaskRunId,
    name: &str,
    value: PublishedValue<V>,
    max_wait: Duration,
) -> Result<PublishedWaitAnswer<V, TaskRunStateCode>, PublishedWaitReason> {
    let call = CallName::WaitPublished;
    let expected = checked!(expected_for(call, name), PublishedWaitReason);
    let value_name = checked!(
        wire::registered_name(call, "value", value.name()),
        PublishedWaitReason
    );
    let max_wait = checked!(wire::max_wait(call, max_wait), PublishedWaitReason);
    match shared
        .link
        .run::<WaitTaskPublished>(WaitTaskPublished {
            run: id.to_core(),
            expected,
            value: value_name,
            max_wait,
        })
        .await
    {
        Ok(TaskPublishedWaitAnswer::Published(seen)) => seen_value(RunId::Task(id.clone()), seen),
        Ok(TaskPublishedWaitAnswer::NoMoreValues { end }) => {
            Ok(PublishedWaitAnswer::NoMoreValues {
                end: crate::mirror::run_end_kind_of_core(end),
            })
        }
        Ok(TaskPublishedWaitAnswer::TimedOut { last_state }) => {
            Ok(PublishedWaitAnswer::NoNewValueYet {
                state: crate::mirror::task_run_state_code_of_core(last_state),
            })
        }
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

/// `Client::wait_published_after` of a task run.
pub(crate) async fn wait_published_task_after<V: Value>(
    shared: &ClientShared,
    id: &TaskRunId,
    name: &str,
    value: PublishedValue<V>,
    after: &ChangeToken,
    max_wait: Duration,
) -> Result<PublishedWaitAnswer<V, TaskRunStateCode>, TokenPublishedWaitReason> {
    let call = CallName::WaitPublished;
    let expected = checked!(expected_for(call, name), TokenPublishedWaitReason);
    let value_name = checked!(
        wire::registered_name(call, "value", value.name()),
        TokenPublishedWaitReason
    );
    let token = checked!(core_change_token(call, after), TokenPublishedWaitReason);
    let max_wait = checked!(wire::max_wait(call, max_wait), TokenPublishedWaitReason);
    match shared
        .link
        .run::<WaitTaskPublishedAfter>(WaitTaskPublishedAfter {
            run: id.to_core(),
            expected,
            value: value_name,
            after: token,
            max_wait,
        })
        .await
    {
        Ok(TaskPublishedWaitAnswer::Published(seen)) => seen_value(RunId::Task(id.clone()), seen),
        Ok(TaskPublishedWaitAnswer::NoMoreValues { end }) => {
            Ok(PublishedWaitAnswer::NoMoreValues {
                end: crate::mirror::run_end_kind_of_core(end),
            })
        }
        Ok(TaskPublishedWaitAnswer::TimedOut { last_state }) => {
            Ok(PublishedWaitAnswer::NoNewValueYet {
                state: crate::mirror::task_run_state_code_of_core(last_state),
            })
        }
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

/// `Client::wait_published` of a workflow run.
pub(crate) async fn wait_published_workflow<V: Value>(
    shared: &ClientShared,
    id: &WorkflowRunId,
    named: NamedWorkflow<'_>,
    value: PublishedValue<V>,
    max_wait: Duration,
) -> Result<PublishedWaitAnswer<V, WorkflowRunStateCode>, PublishedWaitReason> {
    let call = CallName::WaitPublished;
    let expected = checked!(expected_for(call, named.name), PublishedWaitReason);
    let value_name = checked!(
        wire::registered_name(call, "value", value.name()),
        PublishedWaitReason
    );
    let max_wait = checked!(wire::max_wait(call, max_wait), PublishedWaitReason);
    match shared
        .link
        .run::<WaitWorkflowPublished>(WaitWorkflowPublished {
            run: id.to_core(),
            expected,
            form: named.form,
            value: value_name,
            max_wait,
        })
        .await
    {
        Ok(WorkflowPublishedWaitAnswer::Published(seen)) => {
            seen_value(RunId::Workflow(id.clone()), seen)
        }
        Ok(WorkflowPublishedWaitAnswer::NoMoreValues { end }) => {
            Ok(PublishedWaitAnswer::NoMoreValues {
                end: crate::mirror::run_end_kind_of_core(end),
            })
        }
        Ok(WorkflowPublishedWaitAnswer::TimedOut { state }) => {
            Ok(PublishedWaitAnswer::NoNewValueYet {
                state: crate::mirror::workflow_run_state_code_of_core(state),
            })
        }
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

/// `Client::wait_published_after` of a workflow run.
pub(crate) async fn wait_published_workflow_after<V: Value>(
    shared: &ClientShared,
    id: &WorkflowRunId,
    named: NamedWorkflow<'_>,
    value: PublishedValue<V>,
    after: &ChangeToken,
    max_wait: Duration,
) -> Result<PublishedWaitAnswer<V, WorkflowRunStateCode>, TokenPublishedWaitReason> {
    let call = CallName::WaitPublished;
    let expected = checked!(expected_for(call, named.name), TokenPublishedWaitReason);
    let value_name = checked!(
        wire::registered_name(call, "value", value.name()),
        TokenPublishedWaitReason
    );
    let token = checked!(core_change_token(call, after), TokenPublishedWaitReason);
    let max_wait = checked!(wire::max_wait(call, max_wait), TokenPublishedWaitReason);
    match shared
        .link
        .run::<WaitWorkflowPublishedAfter>(WaitWorkflowPublishedAfter {
            run: id.to_core(),
            expected,
            form: named.form,
            value: value_name,
            after: token,
            max_wait,
        })
        .await
    {
        Ok(WorkflowPublishedWaitAnswer::Published(seen)) => {
            seen_value(RunId::Workflow(id.clone()), seen)
        }
        Ok(WorkflowPublishedWaitAnswer::NoMoreValues { end }) => {
            Ok(PublishedWaitAnswer::NoMoreValues {
                end: crate::mirror::run_end_kind_of_core(end),
            })
        }
        Ok(WorkflowPublishedWaitAnswer::TimedOut { state }) => {
            Ok(PublishedWaitAnswer::NoNewValueYet {
                state: crate::mirror::workflow_run_state_code_of_core(state),
            })
        }
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// wait_change, wait_reply, wait_output
// ---------------------------------------------------------------------------------------------------------------------

fn state_seen(
    seen: perennial_core::operations::reads::Seen<
        Box<perennial_core::operations::reads::public_state::PublicWorkflowRunState>,
    >,
) -> Seen<WorkflowRunFacts> {
    Seen {
        value: workflow_run_state_of(&seen.value),
        token: change_token_of(seen.token),
        skipped: seen.skipped,
    }
}

/// `Client::wait_change`.
pub(crate) async fn wait_change(
    shared: &ClientShared,
    id: &WorkflowRunId,
    named: NamedWorkflow<'_>,
    max_wait: Duration,
) -> Result<ChangeWaitAnswer<WorkflowRunFacts>, ChangeWaitReason> {
    let call = CallName::WaitChange;
    let expected = checked!(expected_for(call, named.name), ChangeWaitReason);
    let max_wait = checked!(wire::max_wait(call, max_wait), ChangeWaitReason);
    match shared
        .link
        .run::<WaitChange>(WaitChange {
            run: id.to_core(),
            expected,
            form: named.form,
            max_wait,
        })
        .await
    {
        Ok(StateChangeAnswer::Changed(seen)) => Ok(ChangeWaitAnswer::Seen(state_seen(seen))),
        Ok(StateChangeAnswer::TimedOut { state }) => Ok(ChangeWaitAnswer::NoChangeYet {
            state: crate::mirror::workflow_run_state_code_of_core(state),
        }),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

/// `Client::wait_change_after`.
pub(crate) async fn wait_change_after(
    shared: &ClientShared,
    id: &WorkflowRunId,
    named: NamedWorkflow<'_>,
    after: &ChangeToken,
    max_wait: Duration,
) -> Result<ChangeWaitAnswer<WorkflowRunFacts>, TokenChangeWaitReason> {
    let call = CallName::WaitChange;
    let expected = checked!(expected_for(call, named.name), TokenChangeWaitReason);
    let token = checked!(core_change_token(call, after), TokenChangeWaitReason);
    let max_wait = checked!(wire::max_wait(call, max_wait), TokenChangeWaitReason);
    match shared
        .link
        .run::<WaitChangeAfter>(WaitChangeAfter {
            run: id.to_core(),
            expected,
            form: named.form,
            after: token,
            max_wait,
        })
        .await
    {
        Ok(StateChangeAnswer::Changed(seen)) => Ok(ChangeWaitAnswer::Seen(state_seen(seen))),
        Ok(StateChangeAnswer::TimedOut { state }) => Ok(ChangeWaitAnswer::NoChangeYet {
            state: crate::mirror::workflow_run_state_code_of_core(state),
        }),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

/// `Client::wait_reply`.
pub(crate) async fn wait_reply<R: Value>(
    shared: &ClientShared,
    signaled: &Signaled<R>,
    max_wait: Duration,
) -> Result<ReplyWaitAnswer<R>, ReplyWaitReason> {
    use perennial_core::operations::reads::{ReplyAnswer, ReplyNotComingCause as CoreCause};
    let call = CallName::WaitReply;
    let max_wait = checked!(wire::max_wait(call, max_wait), ReplyWaitReason);
    match shared
        .link
        .run::<WaitReply>(WaitReply {
            sent: signaled.sent,
            max_wait,
        })
        .await
    {
        Ok(ReplyAnswer::Replied(plain)) => {
            let receiver = RunId::Workflow(signaled.run_id.clone());
            decoded(call, receiver, plain.as_bytes()).map(ReplyWaitAnswer::Replied)
        }
        Ok(ReplyAnswer::NotComing {
            cause,
            receiver_end,
        }) => Ok(ReplyWaitAnswer::ReplyNotComing(ReplyNotComing {
            cause: match cause {
                CoreCause::SignalNotConsumed => ReplyNotComingCause::SignalNotConsumed,
                CoreCause::ConsumedWithNoReply => ReplyNotComingCause::ConsumedWithNoReply,
            },
            receiver_end: crate::mirror::run_end_kind_of_core(receiver_end),
        })),
        Ok(ReplyAnswer::TimedOut { receiver_state }) => Ok(ReplyWaitAnswer::StillOpen(StillOpen {
            state: crate::mirror::workflow_run_state_code_of_core(receiver_state),
        })),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

/// `Client::wait_output`.
pub(crate) async fn wait_output(
    shared: &ClientShared,
    id: &TaskRunId,
    name: &str,
    after: Option<OutputPosition>,
    max_wait: Duration,
) -> Result<OutputWaitAnswer, OutputWaitReason> {
    use perennial_core::operations::reads::{
        OutputChunkData, OutputPosition as CorePosition, OutputStart,
        OutputWaitAnswer as CoreAnswer,
    };
    let call = CallName::WaitOutput;
    let expected = checked!(expected_for(call, name), OutputWaitReason);
    let start = match after {
        None => OutputStart::Beginning,
        Some(position) => {
            let attempt = match i16::try_from(position.attempt) {
                Ok(attempt) if attempt >= 1 => attempt,
                _ => {
                    let invalid = wire::invalid_call(
                        call,
                        InvalidCallCode::CountOutOfRange,
                        "after.attempt",
                        format!("attempt {} is outside 1..=32767", position.attempt),
                    );
                    return Err(reason_of_invalid::<OutputWaitReason>(invalid));
                }
            };
            let Ok(number) = i32::try_from(position.number) else {
                let invalid = wire::invalid_call(
                    call,
                    InvalidCallCode::CountOutOfRange,
                    "after.number",
                    format!("chunk number {} exceeds i32::MAX", position.number),
                );
                return Err(reason_of_invalid::<OutputWaitReason>(invalid));
            };
            OutputStart::After(CorePosition { attempt, number })
        }
    };
    let max_wait = checked!(wire::max_wait(call, max_wait), OutputWaitReason);
    match shared
        .link
        .run::<WaitOutput>(WaitOutput {
            run: id.to_core(),
            expected,
            after: start,
            max_wait,
        })
        .await
    {
        Ok(CoreAnswer::Chunks {
            attempt, chunks, ..
        }) => {
            let mut read = Vec::with_capacity(chunks.len());
            for row in chunks {
                match row.data {
                    OutputChunkData::Decoded(data) => read.push(OutputChunk {
                        number: crate::link::narrowed::<_, u32>("wait_output", row.seq),
                        data,
                    }),
                    OutputChunkData::Erased(erased) => {
                        let erased =
                            value_erased(call, RunId::Task(id.clone()), &erased.to_string());
                        return Err(from_any(AnyRefusal::ValueErased(erased)));
                    }
                    OutputChunkData::EndMarker => {}
                }
            }
            Ok(OutputWaitAnswer::OutputRead {
                attempt: crate::link::narrowed::<_, u32>("wait_output", attempt),
                chunks: read,
            })
        }
        Ok(CoreAnswer::Cut { attempt, seq }) => Ok(OutputWaitAnswer::OutputCut {
            position: OutputPosition {
                attempt: crate::link::narrowed::<_, u32>("wait_output", attempt),
                number: crate::link::narrowed::<_, u32>("wait_output", seq),
            },
        }),
        Ok(CoreAnswer::Done(end)) => Ok(OutputWaitAnswer::OutputDone {
            end: crate::mirror::run_end_kind_of_core(end.outcome),
        }),
        Ok(CoreAnswer::TimedOut { last_state }) => Ok(OutputWaitAnswer::NoOutputYet {
            state: crate::mirror::task_run_state_code_of_core(last_state),
        }),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// attempts, steps, step, end hooks, history
// ---------------------------------------------------------------------------------------------------------------------

/// `Client::attempts`.
pub(crate) async fn attempts(
    shared: &ClientShared,
    id: &TaskRunId,
    name: &str,
) -> Result<Vec<AttemptFacts>, ReadReason> {
    let expected = checked!(expected_for(CallName::Attempts, name), ReadReason);
    match shared
        .link
        .run::<ReadAttempts>(ReadAttempts {
            run: id.to_core(),
            expected,
        })
        .await
    {
        Ok(read) => read
            .attempts
            .iter()
            .map(attempt_facts_of)
            .collect::<Result<_, _>>()
            .map_err(|cause| value_unreadable(CallName::Attempts, RunId::Task(id.clone()), cause)),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

/// `Client::steps`.
pub(crate) async fn steps<N: FromAnyRefusal>(
    shared: &ClientShared,
    id: &WorkflowRunId,
    named: NamedWorkflow<'_>,
    page: PageRequest,
) -> Result<Page<StepFacts>, N> {
    let call = CallName::Steps;
    let expected = checked!(expected_for(call, named.name), N);
    let page = checked!(page_asked_of(call, &page), N);
    match shared
        .link
        .run::<ReadSteps>(ReadSteps {
            run: id.to_core(),
            expected,
            form: named.form,
            page,
        })
        .await
    {
        Ok(page) => Ok(Page {
            items: page.items.iter().map(step_facts_of).collect(),
            next_page: page.next.as_ref().map(PageCursor::of_core),
        }),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

fn step_outcome_of<T, E, N: EndReasonWire>(
    step: &PublicWorkflowStep,
    read_value: fn(&[u8]) -> Result<T, String>,
    read_error: fn(&str, &str) -> Result<E, StoredErrorUnread>,
) -> Result<Option<Result<T, StepError<E, N>>>, StepReadFailure> {
    let Some(outcome) = step.outcome.as_ref() else {
        return Ok(None);
    };
    let ended_at = step.ended_at.unwrap_or_else(|| {
        crate::link::defect(
            "steps".to_owned(),
            format!(
                "the step {} ended with an outcome and has no end time",
                step.step_seq
            ),
        )
    });
    let end = step_end_read(outcome, ended_at);
    match end_result_of::<T, E, N>(CallName::Step, end, read_value, read_error) {
        EndResult::Outcome(outcome) => Ok(Some(outcome)),
        EndResult::Erased => Err(StepReadFailure::Erased),
        EndResult::Unreadable(detail) => Err(StepReadFailure::Unreadable(detail)),
        EndResult::UnknownErrorCode(code) => Err(StepReadFailure::UnknownErrorCode(code)),
        EndResult::OutsideReasons(detail) => Err(StepReadFailure::OfAnotherDefinition(detail)),
    }
}

/// The outcome of a step that ran a task (`R::StepOutcome` of a task run ref).
pub(crate) fn task_step_outcome<T: DeserializeOwned, E: StoredError>(
    step: &PublicWorkflowStep,
) -> Result<Option<Result<T, StepError<E, NodeEndReason>>>, StepReadFailure> {
    step_outcome_of(step, value_of_json::<T>, E::read_stored)
}

/// The outcome of a step that ran a durable function as a child.
pub(crate) fn durable_step_outcome<T: DeserializeOwned, E: StoredError>(
    step: &PublicWorkflowStep,
) -> Result<Option<Result<T, StepError<E, ChildStepEndReason>>>, StepReadFailure> {
    step_outcome_of(step, value_of_json::<T>, E::read_stored)
}

/// The outcome of a step that ran a graph as a child.
pub(crate) fn graph_step_outcome<T: DeserializeOwned>(
    step: &PublicWorkflowStep,
) -> Result<Option<Result<T, StepError<NoError, GraphChildStepEndReason>>>, StepReadFailure> {
    step_outcome_of(
        step,
        value_of_json::<T>,
        <NoError as StoredError>::read_stored,
    )
}

/// The outcome of a signal wait node: the payload of the signal that it took.
pub(crate) fn signal_wait_outcome<P: DeserializeOwned>(
    step: &PublicWorkflowStep,
) -> Result<Option<Result<P, StepError<NoError, SignalWaitEndReason>>>, StepReadFailure> {
    step_outcome_of(
        step,
        value_of_json::<P>,
        <NoError as StoredError>::read_stored,
    )
}

/// `Client::step`: one step with the definition that it runs, or one signal wait node with its signal.
pub(crate) async fn step<W: WorkflowRef, D: StepReadDefinition<W>>(
    shared: &ClientShared,
    run: &W,
    address: StepAddress,
    definition: D,
) -> Result<StepState<D::Outcome>, W::StepReadReason> {
    let call = CallName::Step;
    let named = run.named_workflow();
    let expected = checked!(expected_for(call, named.name), W::StepReadReason);
    let step_address = checked!(step_address_of(call, address), W::StepReadReason);
    let step_definition = checked!(definition.named_definition(), W::StepReadReason);
    let request = ReadStep {
        run: run.id().to_core(),
        expected,
        form: named.form,
        step: step_address,
        definition: step_definition,
    };
    match shared.link.run::<ReadStep>(request).await {
        Ok(public_step) => {
            let facts = step_facts_of(&public_step);
            let unread = |code: DeployCode, detail: String| -> W::StepReadReason {
                from_any(AnyRefusal::DeployError(DeployError {
                    code,
                    subject: ReasonSubject {
                        call,
                        target: Some(ReasonTarget::Run(RunId::Workflow(run.id().clone()))),
                    },
                    detail,
                }))
            };
            match D::outcome_of(&public_step) {
                Ok(outcome) => Ok(StepState { facts, outcome }),
                Err(StepReadFailure::Erased) => {
                    let erased =
                        value_erased(call, RunId::Workflow(run.id().clone()), KEY_DESTROYED);
                    Err(from_any(AnyRefusal::ValueErased(erased)))
                }
                Err(StepReadFailure::Unreadable(detail)) => {
                    Err(unread(DeployCode::RunValueUnreadable, detail))
                }
                Err(StepReadFailure::UnknownErrorCode(code)) => Err(unread(
                    DeployCode::RunErrorCodeUnknown,
                    error_code_unknown(&code),
                )),
                Err(StepReadFailure::OfAnotherDefinition(detail)) => {
                    Err(reason_of_invalid(wire::invalid_call(
                        call,
                        InvalidCallCode::StepOfAnotherDefinition,
                        "step",
                        detail,
                    )))
                }
            }
        }
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

fn end_hooks_of(answer: perennial_core::operations::reads::EndHooksAnswer) -> EndHooksReadAnswer {
    use perennial_core::operations::reads::{EndHooksAnswer as Core, HookRun};
    match answer {
        Core::SubjectNotEnded => EndHooksReadAnswer::SubjectNotEnded,
        Core::Started(runs) => EndHooksReadAnswer::Found(
            runs.into_iter()
                .map(|hook| match hook {
                    HookRun::Task(id) => RunId::Task(task_run_of(id)),
                    HookRun::Workflow(id) => RunId::Workflow(workflow_run_of(id)),
                })
                .collect(),
        ),
    }
}

/// `Client::end_hooks`.
pub(crate) async fn end_hooks(
    shared: &ClientShared,
    id: &WorkflowRunId,
    named: NamedWorkflow<'_>,
) -> Result<EndHooksReadAnswer, ReadReason> {
    let expected = checked!(expected_for(CallName::EndHooks, named.name), ReadReason);
    match shared
        .link
        .run::<ReadRunEndHooks>(ReadRunEndHooks {
            run: id.to_core(),
            expected,
            form: named.form,
        })
        .await
    {
        Ok(answer) => Ok(end_hooks_of(answer)),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

/// `Client::step_end_hooks`.
pub(crate) async fn step_end_hooks<N: FromAnyRefusal>(
    shared: &ClientShared,
    id: &WorkflowRunId,
    named: NamedWorkflow<'_>,
    address: StepAddress,
) -> Result<EndHooksReadAnswer, N> {
    let call = CallName::EndHooks;
    let expected = checked!(expected_for(call, named.name), N);
    let step_address = checked!(step_address_of(call, address), N);
    match shared
        .link
        .run::<ReadStepEndHooks>(ReadStepEndHooks {
            run: id.to_core(),
            expected,
            form: named.form,
            step: step_address,
        })
        .await
    {
        Ok(answer) => Ok(end_hooks_of(answer)),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

/// `Client::history`.
pub(crate) async fn history(
    shared: &ClientShared,
    id: &WorkflowRunId,
    named: NamedWorkflow<'_>,
    page: PageRequest,
) -> Result<Page<HistoryRow>, PageReadReason> {
    let call = CallName::History;
    let expected = checked!(expected_for(call, named.name), PageReadReason);
    let page = checked!(page_asked_of(call, &page), PageReadReason);
    match shared
        .link
        .run::<ReadHistory>(ReadHistory {
            run: id.to_core(),
            expected,
            form: named.form,
            page,
        })
        .await
    {
        Ok(page) => Ok(Page {
            items: page
                .items
                .into_iter()
                .map(|item| HistoryRow {
                    at: item.at,
                    event: crate::events_map::workflow_run_event_of_notice(&item.notice),
                })
                .collect(),
            next_page: page.next.as_ref().map(PageCursor::of_core),
        }),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// workflow_run, run_for_key
// ---------------------------------------------------------------------------------------------------------------------

/// `Client::workflow_run`: the ref of the form that a workflow run has, from its id alone. The core reads no value of
/// the run, so the client needs no value codec.
pub(crate) async fn workflow_run(
    runner: &CallRunner,
    id: &WorkflowRunId,
) -> Result<EncodedWorkflowRunRef, WorkflowRunReadReason> {
    let request = ReadWorkflowDefinition { run: id.to_core() };
    match runner.run::<ReadWorkflowDefinition>(request).await {
        Ok(found) => {
            let name = found.workflow_name;
            let version = version_of(found.version);
            Ok(match found.form {
                perennial_core::definitions::WorkflowForm::Graph => {
                    EncodedWorkflowRunRef::Graph(GraphRunRef::of_parts(id.clone(), name, version))
                }
                perennial_core::definitions::WorkflowForm::DurableFunction => {
                    EncodedWorkflowRunRef::DurableFunction(DurableRunRef::of_parts(
                        id.clone(),
                        name,
                        version,
                    ))
                }
            })
        }
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

/// `Client::run_for_key`.
pub(crate) async fn run_for_key<R>(
    shared: &ClientShared,
    definition: DefinitionRef<R>,
    key: &str,
) -> Result<RunForKeyAnswer<R>, RunForKeyReason> {
    use perennial_core::operations::sends::keyed::{
        KeyedTaskRunRead, KeyedWorkflowRunRead, TaskRunForKey, WorkflowRunForKey,
    };
    use perennial_core::refusal::KeyText;
    let call = CallName::RunForKey;
    let key_text = KeyText::new(key.to_owned()).map_err(|refused| {
        reason_of_invalid::<RunForKeyReason>(wire::invalid_call(
            call,
            crate::link::invalid_call_code_of_core(refused.invalid_call()),
            "key",
            refused.to_string(),
        ))
    })?;
    let name = checked!(
        wire::registered_name(call, "definition", definition.name()),
        RunForKeyReason
    );
    let keyed = |run: R, end: Option<perennial_core::catalog::RunEndKind>| match end {
        None => KeyedRun::Open(KeyedRunOpen { run }),
        Some(end) => KeyedRun::Ended(KeyedRunEnded {
            run,
            end: crate::mirror::run_end_kind_of_core(end),
        }),
    };
    if definition.version().is_some() {
        match shared
            .link
            .run::<WorkflowRunForKey>(WorkflowRunForKey {
                workflow: name,
                key: key_text,
            })
            .await
        {
            Ok(KeyedWorkflowRunRead::Found {
                workflow_run_id,
                version,
                end_kind,
                ..
            }) => Ok(RunForKeyAnswer::Found(keyed(
                definition.make_ref_of_version(
                    workflow_run_id,
                    version.map(|version| {
                        crate::link::narrowed::<i16, u16>("the version of a run", version)
                    }),
                ),
                end_kind,
            ))),
            Ok(KeyedWorkflowRunRead::NoKeyRow) => Ok(RunForKeyAnswer::NoRunForKey),
            Err(refusal) => Err(refusal_of(refusal)),
        }
    } else {
        match shared
            .link
            .run::<TaskRunForKey>(TaskRunForKey {
                task: name,
                key: key_text,
            })
            .await
        {
            Ok(KeyedTaskRunRead::Found {
                task_run_id,
                end_kind,
                ..
            }) => Ok(RunForKeyAnswer::Found(keyed(
                definition.make_ref(task_run_id),
                end_kind,
            ))),
            Ok(KeyedTaskRunRead::NoKeyRow) => Ok(RunForKeyAnswer::NoRunForKey),
            Err(refusal) => Err(refusal_of(refusal)),
        }
    }
}

/// How a step read names its step.
pub(crate) fn address_of<S: IntoStepAddress>(step: S) -> StepAddress {
    step.into_address()
}
