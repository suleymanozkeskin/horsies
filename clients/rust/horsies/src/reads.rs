//! The reads and the waits of the shared: state, input, published values, the waits, attempts, steps, end hooks,
//! history and the run of a key. Each call builds its request, runs it through the [`Link`](crate::link::Link) and
//! maps the answer and the refusal to the v10 types. A read of a run takes `(shared, id, name, ..)`: the id of the
//! run and the name of its definition (empty for a ref made by `of_id`). No call here raises: a value that does not
//! read as its type is a defect of the stored data, and a refusal that a reason set does not list is a defect of the
//! core.

use std::time::Duration;

use horsies_core::operations::reads::public_state::PublicWorkflowStep;
use horsies_core::operations::reads::{
    ExpectedDefinition, PublishedRead, ReadAttempts, ReadHistory, ReadRunEndHooks, ReadStep,
    ReadStepEndHooks, ReadSteps, ReadTaskInput, ReadTaskPublished, ReadTaskState,
    ReadWorkflowInput, ReadWorkflowPublished, ReadWorkflowState, StateChangeAnswer,
    TaskPublishedWaitAnswer, TaskWaitAnswer, WaitChange, WaitChangeAfter, WaitOutput, WaitReply,
    WaitTaskPublished, WaitTaskPublishedAfter, WaitTaskRun, WaitWorkflowPublished,
    WaitWorkflowPublishedAfter, WaitWorkflowRun, WorkflowPublishedWaitAnswer, WorkflowWaitAnswer,
};
use serde::de::DeserializeOwned;

use crate::calls::reason_of_invalid;
use crate::client::{ClientShared, PageRequest};
use crate::code_sets::*;
use crate::definitions::{DefinitionRef, NoError, PublishedValue, Value};
use crate::error_codec::EndReasonWire;
use crate::link::CallRunner;
use crate::outcomes::*;
use crate::reasons::*;
use crate::refusal_map::{AnyRefusal, FromAnyRefusal, from_any, refusal_of};
use crate::run_ops::{
    IntoStepAddress, StepAddress, StepReadFailure, StoredError, read_stored_value,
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

/// Reads stored bytes as the type `V`. A stored value that does not read as its type is a defect: the types of a ref
/// come from the definition that wrote the value.
fn decoded<V: DeserializeOwned>(call: CallName, bytes: &[u8]) -> V {
    match read_stored_value::<V>(bytes) {
        Ok(value) => value,
        Err(cause) => crate::link::defect(
            format!("{call:?}"),
            format!("a stored value does not read as its type: {cause}"),
        ),
    }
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
) -> Result<horsies_core::operations::reads::ChangeToken, InvalidCall> {
    horsies_core::operations::reads::ChangeToken::from_bytes(&after.to_core().0).map_err(|cause| {
        wire::invalid_call(
            call,
            InvalidCallCode::TextFormMalformed,
            "after",
            cause.to_string(),
        )
    })
}

fn change_token_of(token: horsies_core::operations::reads::ChangeToken) -> ChangeToken {
    ChangeToken::of_core(horsies_core::text_forms::ChangeTokenText(
        token.to_bytes().to_vec(),
    ))
}

/// The page that a list call asks for, checked against the bounds of the wire.
pub(crate) fn page_asked_of(
    call: CallName,
    page: &PageRequest,
) -> Result<horsies_core::operations::reads::PageAsked, InvalidCall> {
    let size = horsies_core::operations::wire::families::reads::PageSize::new(page.size() as usize)
        .map_err(|refused| {
            wire::invalid_call(
                call,
                crate::link::invalid_call_code_of_core(refused.invalid_call()),
                "page.size",
                refused.to_string(),
            )
        })?;
    let after = match page.after_cursor() {
        None => None,
        Some(cursor) => Some(
            horsies_core::text_forms::PageCursorText::parse(cursor.as_text())
                .map_err(|err| crate::link::invalid_text(&err))?,
        ),
    };
    Ok(horsies_core::operations::reads::PageAsked { size, after })
}

fn step_address_of(
    call: CallName,
    address: StepAddress,
) -> Result<horsies_core::operations::wire::families::reads::StepAddress, InvalidCall> {
    match address {
        StepAddress::Node(node) => {
            horsies_core::operations::wire::families::reads::StepAddress::node(node).map_err(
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
            Ok(horsies_core::operations::wire::families::reads::StepAddress::number(seq))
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

fn wait_error_of<E, N>(refusal: horsies_core::refusal::Refusal) -> WaitError<E, N> {
    WaitError::NotRead(refusal_of::<WaitReadReason>(refusal))
}

fn end_to_answer<T, E, N: EndReasonWire, S>(
    call: CallName,
    run: RunId,
    end: EndRead,
    read_error: fn(&str, &str) -> Result<E, String>,
) -> Result<WaitAnswer<T, S>, WaitError<E, N>>
where
    T: DeserializeOwned,
{
    match end_result_of::<T, E, N>("wait", end, read_stored_value::<T>, read_error) {
        EndResult::Outcome(Ok(value)) => Ok(WaitAnswer::Completed(value)),
        EndResult::Outcome(Err(StepError::Failed(error))) => Err(WaitError::Failed(error)),
        EndResult::Outcome(Err(StepError::NotCompleted(not_completed))) => {
            Err(WaitError::NotCompleted(not_completed))
        }
        EndResult::Erased => Err(WaitError::NotRead(WaitReadReason::ValueErased(
            value_erased(call, run, KEY_DESTROYED),
        ))),
        EndResult::Unreadable(detail) => Err(WaitError::NotRead(WaitReadReason::DeployError(
            DeployError {
                code: WaitRunDeploy::RunValueUnreadable,
                subject: ReasonSubject {
                    call,
                    target: Some(ReasonTarget::Run(run)),
                },
                detail,
            },
        ))),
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
            task_end_read(&end),
            E::read_stored,
        ),
        Err(refusal) => Err(wait_error_of(refusal)),
    }
}

/// `Client::wait` of a workflow run, with the end reasons `N` of its kind.
pub(crate) async fn wait_workflow<T: DeserializeOwned, E: StoredError, N: EndReasonWire>(
    shared: &ClientShared,
    id: &WorkflowRunId,
    name: &str,
    max_wait: Duration,
) -> Result<WaitAnswer<T, WorkflowRunStateCode>, WaitError<E, N>> {
    let call = CallName::Wait;
    let invalid =
        |invalid: InvalidCall| WaitError::NotRead(reason_of_invalid::<WaitReadReason>(invalid));
    let expected = expected_for(call, name).map_err(invalid)?;
    let max_wait = wire::max_wait(call, max_wait).map_err(invalid)?;
    match shared
        .link
        .run::<WaitWorkflowRun>(WaitWorkflowRun {
            run: id.to_core(),
            expected,
            max_wait,
        })
        .await
    {
        Ok(WorkflowWaitAnswer::TimedOut { state }) => Ok(WaitAnswer::StillOpen(StillOpen {
            state: crate::mirror::workflow_run_state_code_of_core(state),
        })),
        Ok(WorkflowWaitAnswer::Ended(state)) => match &state.end {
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
) -> Result<TaskRunState, ReadReason> {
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
    name: &str,
) -> Result<WorkflowRunState, ReadReason> {
    let expected = checked!(expected_for(CallName::State, name), ReadReason);
    match runner
        .run::<ReadWorkflowState>(ReadWorkflowState {
            run: id.to_core(),
            expected,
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
) -> Result<In, ValueReadReason> {
    let expected = checked!(expected_for(CallName::Input, name), ValueReadReason);
    match shared
        .link
        .run::<ReadTaskInput>(ReadTaskInput {
            run: id.to_core(),
            expected,
        })
        .await
    {
        Ok(value) => Ok(decoded(CallName::Input, value.as_bytes())),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

/// `Client::input` of a workflow run.
pub(crate) async fn input_workflow<In: DeserializeOwned>(
    shared: &ClientShared,
    id: &WorkflowRunId,
    name: &str,
) -> Result<In, ValueReadReason> {
    let expected = checked!(expected_for(CallName::Input, name), ValueReadReason);
    match shared
        .link
        .run::<ReadWorkflowInput>(ReadWorkflowInput {
            run: id.to_core(),
            expected,
        })
        .await
    {
        Ok(value) => Ok(decoded(CallName::Input, value.as_bytes())),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// published values
// ---------------------------------------------------------------------------------------------------------------------

fn published_answer<V: Value>(read: PublishedRead) -> PublishedAnswer<V> {
    match read {
        PublishedRead::Published(fact) => {
            PublishedAnswer::Published(decoded(CallName::Published, fact.value.as_bytes()))
        }
        PublishedRead::NotPublishedYet => PublishedAnswer::NotPublishedYet,
    }
}

/// `Client::published` of a task run.
pub(crate) async fn published_task<V: Value>(
    runner: &CallRunner,
    id: &TaskRunId,
    name: &str,
    value: PublishedValue<V>,
) -> Result<PublishedAnswer<V>, PublishedReadReason> {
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
        Ok(read) => Ok(published_answer(read)),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

/// `Client::published` of a workflow run.
pub(crate) async fn published_workflow<V: Value>(
    runner: &CallRunner,
    id: &WorkflowRunId,
    name: &str,
    value: PublishedValue<V>,
) -> Result<PublishedAnswer<V>, PublishedReadReason> {
    let call = CallName::Published;
    let expected = checked!(expected_for(call, name), PublishedReadReason);
    let value_name = checked!(
        wire::registered_name(call, "value", value.name()),
        PublishedReadReason
    );
    match runner
        .run::<ReadWorkflowPublished>(ReadWorkflowPublished {
            run: id.to_core(),
            expected,
            value: value_name,
        })
        .await
    {
        Ok(read) => Ok(published_answer(read)),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

fn seen_value<V: Value>(
    seen: horsies_core::operations::reads::Seen<horsies_core::operations::reads::PlainValue>,
) -> Seen<V> {
    Seen {
        value: decoded(CallName::WaitPublished, seen.value.as_bytes()),
        token: change_token_of(seen.token),
        skipped: seen.skipped,
    }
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
        Ok(TaskPublishedWaitAnswer::Published(seen)) => {
            Ok(PublishedWaitAnswer::Seen(seen_value(seen)))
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
) -> Result<PublishedWaitAnswer<V, TaskRunStateCode>, PublishedWaitAfterReason> {
    let call = CallName::WaitPublished;
    let expected = checked!(expected_for(call, name), PublishedWaitAfterReason);
    let value_name = checked!(
        wire::registered_name(call, "value", value.name()),
        PublishedWaitAfterReason
    );
    let token = checked!(core_change_token(call, after), PublishedWaitAfterReason);
    let max_wait = checked!(wire::max_wait(call, max_wait), PublishedWaitAfterReason);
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
        Ok(TaskPublishedWaitAnswer::Published(seen)) => {
            Ok(PublishedWaitAnswer::Seen(seen_value(seen)))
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
    name: &str,
    value: PublishedValue<V>,
    max_wait: Duration,
) -> Result<PublishedWaitAnswer<V, WorkflowRunStateCode>, PublishedWaitReason> {
    let call = CallName::WaitPublished;
    let expected = checked!(expected_for(call, name), PublishedWaitReason);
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
            value: value_name,
            max_wait,
        })
        .await
    {
        Ok(WorkflowPublishedWaitAnswer::Published(seen)) => {
            Ok(PublishedWaitAnswer::Seen(seen_value(seen)))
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
    name: &str,
    value: PublishedValue<V>,
    after: &ChangeToken,
    max_wait: Duration,
) -> Result<PublishedWaitAnswer<V, WorkflowRunStateCode>, PublishedWaitAfterReason> {
    let call = CallName::WaitPublished;
    let expected = checked!(expected_for(call, name), PublishedWaitAfterReason);
    let value_name = checked!(
        wire::registered_name(call, "value", value.name()),
        PublishedWaitAfterReason
    );
    let token = checked!(core_change_token(call, after), PublishedWaitAfterReason);
    let max_wait = checked!(wire::max_wait(call, max_wait), PublishedWaitAfterReason);
    match shared
        .link
        .run::<WaitWorkflowPublishedAfter>(WaitWorkflowPublishedAfter {
            run: id.to_core(),
            expected,
            value: value_name,
            after: token,
            max_wait,
        })
        .await
    {
        Ok(WorkflowPublishedWaitAnswer::Published(seen)) => {
            Ok(PublishedWaitAnswer::Seen(seen_value(seen)))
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
    seen: horsies_core::operations::reads::Seen<
        Box<horsies_core::operations::reads::public_state::PublicWorkflowRunState>,
    >,
) -> Seen<WorkflowRunState> {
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
    name: &str,
    max_wait: Duration,
) -> Result<StateWaitAnswer<WorkflowRunState>, StateWaitReason> {
    let call = CallName::WaitChange;
    let expected = checked!(expected_for(call, name), StateWaitReason);
    let max_wait = checked!(wire::max_wait(call, max_wait), StateWaitReason);
    match shared
        .link
        .run::<WaitChange>(WaitChange {
            run: id.to_core(),
            expected,
            max_wait,
        })
        .await
    {
        Ok(StateChangeAnswer::Changed(seen)) => Ok(StateWaitAnswer::Seen(state_seen(seen))),
        Ok(StateChangeAnswer::TimedOut { state }) => Ok(StateWaitAnswer::NoChangeYet {
            state: crate::mirror::workflow_run_state_code_of_core(state),
        }),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

/// `Client::wait_change_after`.
pub(crate) async fn wait_change_after(
    shared: &ClientShared,
    id: &WorkflowRunId,
    name: &str,
    after: &ChangeToken,
    max_wait: Duration,
) -> Result<StateWaitAnswer<WorkflowRunState>, StateWaitAfterReason> {
    let call = CallName::WaitChange;
    let expected = checked!(expected_for(call, name), StateWaitAfterReason);
    let token = checked!(core_change_token(call, after), StateWaitAfterReason);
    let max_wait = checked!(wire::max_wait(call, max_wait), StateWaitAfterReason);
    match shared
        .link
        .run::<WaitChangeAfter>(WaitChangeAfter {
            run: id.to_core(),
            expected,
            after: token,
            max_wait,
        })
        .await
    {
        Ok(StateChangeAnswer::Changed(seen)) => Ok(StateWaitAnswer::Seen(state_seen(seen))),
        Ok(StateChangeAnswer::TimedOut { state }) => Ok(StateWaitAnswer::NoChangeYet {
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
    use horsies_core::operations::reads::{ReplyAnswer, ReplyNotComingCause as CoreCause};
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
            Ok(ReplyWaitAnswer::Replied(decoded(call, plain.as_bytes())))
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
    use horsies_core::operations::reads::{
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
            attempt,
            chunks,
            end_marker,
            ..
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
                end_marker: end_marker.and_then(|marker| u32::try_from(marker).ok()),
            })
        }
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
        Ok(read) => Ok(read.attempts.iter().map(attempt_facts_of).collect()),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

/// `Client::steps`.
pub(crate) async fn steps<N: FromAnyRefusal>(
    shared: &ClientShared,
    id: &WorkflowRunId,
    name: &str,
    page: PageRequest,
) -> Result<Page<StepFacts>, N> {
    let call = CallName::Steps;
    let expected = checked!(expected_for(call, name), N);
    let page = checked!(page_asked_of(call, &page), N);
    match shared
        .link
        .run::<ReadSteps>(ReadSteps {
            run: id.to_core(),
            expected,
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
    read_error: fn(&str, &str) -> Result<E, String>,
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
    match end_result_of::<T, E, N>(
        "step",
        step_end_read(outcome, ended_at),
        read_value,
        read_error,
    ) {
        EndResult::Outcome(outcome) => Ok(Some(outcome)),
        EndResult::Erased => Err(StepReadFailure::Erased),
        EndResult::Unreadable(detail) => Err(StepReadFailure::Unreadable(detail)),
    }
}

/// The outcome of a step that ran a task (`R::StepOutcome` of a task run ref).
pub(crate) fn task_step_outcome<T: DeserializeOwned, E: StoredError>(
    step: &PublicWorkflowStep,
) -> Result<Option<Result<T, StepError<E, NodeEndReason>>>, StepReadFailure> {
    step_outcome_of(step, read_stored_value::<T>, E::read_stored)
}

/// The outcome of a step that ran a durable function as a child.
pub(crate) fn durable_step_outcome<T: DeserializeOwned, E: StoredError>(
    step: &PublicWorkflowStep,
) -> Result<Option<Result<T, StepError<E, ChildStepEndReason>>>, StepReadFailure> {
    step_outcome_of(step, read_stored_value::<T>, E::read_stored)
}

/// The outcome of a step that ran a graph as a child.
pub(crate) fn graph_step_outcome<T: DeserializeOwned>(
    step: &PublicWorkflowStep,
) -> Result<Option<Result<T, StepError<NoError, GraphChildStepEndReason>>>, StepReadFailure> {
    step_outcome_of(
        step,
        read_stored_value::<T>,
        <NoError as StoredError>::read_stored,
    )
}

/// `Client::step`: one step with the definition that it ran.
pub(crate) async fn step<W: WorkflowRef, R: RunRef>(
    shared: &ClientShared,
    run: &W,
    address: StepAddress,
    definition: DefinitionRef<R>,
) -> Result<StepState<R::StepOutcome>, W::StepReadReason> {
    use horsies_core::operations::wire::families::reads::StepDefinition;
    let call = CallName::Step;
    let name = run.definition_name();
    let expected = checked!(expected_for(call, name), W::StepReadReason);
    let step_address = checked!(step_address_of(call, address), W::StepReadReason);
    let definition_name = checked!(
        wire::registered_name(call, "definition", definition.name()),
        W::StepReadReason
    );
    let step_definition = match definition.version().is_some() {
        true => StepDefinition::workflow(definition_name),
        false => StepDefinition::task(definition_name),
    };
    let request = ReadStep {
        run: run.id().to_core(),
        expected,
        step: step_address,
        definition: step_definition,
    };
    match shared.link.run::<ReadStep>(request).await {
        Ok(public_step) => {
            let facts = step_facts_of(&public_step);
            match R::step_outcome(&public_step) {
                Ok(outcome) => Ok(StepState { facts, outcome }),
                Err(StepReadFailure::Erased) => {
                    let erased =
                        value_erased(call, RunId::Workflow(run.id().clone()), KEY_DESTROYED);
                    Err(from_any(AnyRefusal::ValueErased(erased)))
                }
                Err(StepReadFailure::Unreadable(detail)) => {
                    let subject = ReasonSubject {
                        call,
                        target: Some(ReasonTarget::Run(RunId::Workflow(run.id().clone()))),
                    };
                    Err(from_any(AnyRefusal::DeployError(DeployError {
                        code: DeployCode::RunValueUnreadable,
                        subject,
                        detail,
                    })))
                }
            }
        }
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

fn end_hooks_of(answer: horsies_core::operations::reads::EndHooksAnswer) -> EndHooksAnswer {
    use horsies_core::operations::reads::{EndHooksAnswer as Core, HookRun};
    match answer {
        Core::SubjectNotEnded => EndHooksAnswer::SubjectNotEnded,
        Core::Started(runs) => EndHooksAnswer::Found(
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
    name: &str,
) -> Result<EndHooksAnswer, ReadReason> {
    let expected = checked!(expected_for(CallName::EndHooks, name), ReadReason);
    match shared
        .link
        .run::<ReadRunEndHooks>(ReadRunEndHooks {
            run: id.to_core(),
            expected,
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
    name: &str,
    address: StepAddress,
) -> Result<EndHooksAnswer, N> {
    let call = CallName::EndHooks;
    let expected = checked!(expected_for(call, name), N);
    let step_address = checked!(step_address_of(call, address), N);
    match shared
        .link
        .run::<ReadStepEndHooks>(ReadStepEndHooks {
            run: id.to_core(),
            expected,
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
    name: &str,
    page: PageRequest,
) -> Result<Page<HistoryRow>, PageReadReason> {
    let call = CallName::History;
    let expected = checked!(expected_for(call, name), PageReadReason);
    let page = checked!(page_asked_of(call, &page), PageReadReason);
    match shared
        .link
        .run::<ReadHistory>(ReadHistory {
            run: id.to_core(),
            expected,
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

/// `Client::workflow_run`: the ref of the form that a workflow run has, from its id alone.
pub(crate) async fn workflow_run(
    runner: &CallRunner,
    id: &WorkflowRunId,
) -> Result<EncodedWorkflowRunRef, WorkflowRunReadReason> {
    let request = ReadWorkflowState {
        run: id.to_core(),
        expected: ExpectedDefinition::Any,
    };
    match runner.run::<ReadWorkflowState>(request).await {
        Ok(state) => {
            let facts = &state.run;
            let name = facts.workflow_name.clone();
            let version = version_of(facts.version);
            Ok(match facts.form {
                horsies_core::definitions::WorkflowForm::Graph => {
                    EncodedWorkflowRunRef::Graph(GraphRunRef::of_parts(id.clone(), name, version))
                }
                horsies_core::definitions::WorkflowForm::DurableFunction => {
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
    use horsies_core::operations::sends::keyed::{
        KeyedTaskRunRead, KeyedWorkflowRunRead, TaskRunForKey, WorkflowRunForKey,
    };
    use horsies_core::refusal::KeyText;
    let call = CallName::RunForKey;
    let key_text = KeyText::new(key.to_owned()).map_err(|refused| {
        reason_of_invalid::<RunForKeyReason>(wire::invalid_call(
            call,
            InvalidCallCode::TextSizeOutOfRange,
            "key",
            refused.to_string(),
        ))
    })?;
    let name = checked!(
        wire::registered_name(call, "definition", definition.name()),
        RunForKeyReason
    );
    let keyed = |run: R, end: Option<horsies_core::catalog::RunEndKind>| match end {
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
                end_kind,
                ..
            }) => Ok(RunForKeyAnswer::Found(keyed(
                definition.make_ref(workflow_run_id),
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
