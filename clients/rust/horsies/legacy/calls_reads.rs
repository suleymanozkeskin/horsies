//! The reads of the stored values of a run: its input and its published values.

use horsies_core::operations::reads::{
    PublishedRead, ReadTaskInput, ReadTaskPublished, ReadWorkflowInput, ReadWorkflowPublished,
};

use crate::app::*;
use crate::calls::{expected_for, refusal_from_struct};
use crate::definitions::{PublishedValue, Value};
use crate::refusal_map::refusal_of;
use crate::results::*;
use crate::runs::*;
use crate::wire;

/// The value of the stored bytes of a run, read as the type `V`. A stored value that does not read as its type is a
/// defect: the types of a ref come from the definition that wrote the value.
fn decoded<V>(call: CallName, read: fn(&[u8]) -> Result<V, String>, bytes: &[u8]) -> V {
    match read(bytes) {
        Ok(value) => value,
        Err(cause) => crate::link::defect(
            format!("{call:?}"),
            format!("a stored value does not read as its type: {cause}"),
        ),
    }
}

/// `Client::input` of a task run.
pub(crate) async fn input_task<In, T, E>(
    client: &Client,
    run: &TaskRunRef<In, T, E>,
) -> Result<In, ValueReadError> {
    let expected = match expected_for(CallName::Input, run.task_name()) {
        Ok(expected) => expected,
        Err(invalid) => return Err(ValueReadError::Refused(refusal_from_struct(invalid))),
    };
    match client
        .shared
        .link
        .run::<ReadTaskInput>(ReadTaskInput {
            run: run.id().to_core(),
            expected,
        })
        .await
    {
        Ok(value) => Ok(decoded(
            CallName::Input,
            run.codec().input,
            value.as_bytes(),
        )),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

/// `Client::input` of a workflow run.
pub(crate) async fn input_workflow<In, T, E>(
    client: &Client,
    run: &WorkflowRunRef<In, T, E>,
) -> Result<In, ValueReadError> {
    let expected = match expected_for(CallName::Input, run.workflow_name()) {
        Ok(expected) => expected,
        Err(invalid) => return Err(ValueReadError::Refused(refusal_from_struct(invalid))),
    };
    match client
        .shared
        .link
        .run::<ReadWorkflowInput>(ReadWorkflowInput {
            run: run.id().to_core(),
            expected,
        })
        .await
    {
        Ok(value) => Ok(decoded(
            CallName::Input,
            run.codec().input,
            value.as_bytes(),
        )),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

/// The latest value that `run` published under `name`: its bytes, or none when it has published none yet.
fn published_bytes(read: PublishedRead) -> Option<Vec<u8>> {
    match read {
        PublishedRead::Published(fact) => Some(fact.value.into_bytes()),
        PublishedRead::NotPublishedYet => None,
    }
}

/// `Client::published` of a task run.
pub(crate) async fn published_task<In, T, E, V: Value>(
    client: &Client,
    run: &TaskRunRef<In, T, E>,
    value: PublishedValue<V>,
) -> Result<Option<V>, ValueReadError> {
    let runner = crate::link::CallRunner::client(client.shared.link.clone());
    published_task_on(&runner, run, value).await
}

pub(crate) async fn published_task_on<In, T, E, V: Value>(
    runner: &crate::link::CallRunner,
    run: &TaskRunRef<In, T, E>,
    value: PublishedValue<V>,
) -> Result<Option<V>, ValueReadError> {
    let call = CallName::Published;
    let expected = match expected_for(call, run.task_name()) {
        Ok(expected) => expected,
        Err(invalid) => return Err(ValueReadError::Refused(refusal_from_struct(invalid))),
    };
    let name = match wire::registered_name(call, "value", value.name()) {
        Ok(name) => name,
        Err(invalid) => return Err(ValueReadError::Refused(refusal_from_struct(invalid))),
    };
    match runner
        .run::<ReadTaskPublished>(ReadTaskPublished {
            run: run.id().to_core(),
            expected,
            value: name,
        })
        .await
    {
        Ok(read) => Ok(published_bytes(read).map(|bytes| {
            decoded(
                call,
                |bytes| serde_json::from_slice::<V>(bytes).map_err(|cause| cause.to_string()),
                &bytes,
            )
        })),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

/// `Client::published` of a workflow run.
pub(crate) async fn published_workflow<In, T, E, V: Value>(
    client: &Client,
    run: &WorkflowRunRef<In, T, E>,
    value: PublishedValue<V>,
) -> Result<Option<V>, ValueReadError> {
    let runner = crate::link::CallRunner::client(client.shared.link.clone());
    published_workflow_on(&runner, run, value).await
}

pub(crate) async fn published_workflow_on<In, T, E, V: Value>(
    runner: &crate::link::CallRunner,
    run: &WorkflowRunRef<In, T, E>,
    value: PublishedValue<V>,
) -> Result<Option<V>, ValueReadError> {
    let call = CallName::Published;
    let expected = match expected_for(call, run.workflow_name()) {
        Ok(expected) => expected,
        Err(invalid) => return Err(ValueReadError::Refused(refusal_from_struct(invalid))),
    };
    let name = match wire::registered_name(call, "value", value.name()) {
        Ok(name) => name,
        Err(invalid) => return Err(ValueReadError::Refused(refusal_from_struct(invalid))),
    };
    match runner
        .run::<ReadWorkflowPublished>(ReadWorkflowPublished {
            run: run.id().to_core(),
            expected,
            value: name,
        })
        .await
    {
        Ok(read) => Ok(published_bytes(read).map(|bytes| {
            decoded(
                call,
                |bytes| serde_json::from_slice::<V>(bytes).map_err(|cause| cause.to_string()),
                &bytes,
            )
        })),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// run_for_key
// ---------------------------------------------------------------------------------------------------------------------

pub(crate) async fn run_for_key<R>(
    client: &Client,
    definition: crate::definitions::DefinitionRef<R>,
    key: &str,
) -> Result<Option<KeyedRun<R>>, InfrastructureRefusal> {
    use horsies_core::operations::sends::keyed::{TaskRunForKey, WorkflowRunForKey};
    use horsies_core::refusal::KeyText;

    let call = CallName::RunForKey;
    let key_text = KeyText::new(key.to_owned()).map_err(|refused| {
        refusal_from_struct::<InfrastructureRefusal>(wire::invalid_call(
            call,
            InvalidCallCode::TextSizeOutOfRange,
            "key",
            refused.to_string(),
        ))
    })?;
    if definition.is_workflow() {
        let workflow = wire::registered_name(call, "definition", definition.name())
            .map_err(refusal_from_struct::<InfrastructureRefusal>)?;
        match client
            .shared
            .link
            .run::<WorkflowRunForKey>(WorkflowRunForKey {
                workflow,
                key: key_text,
            })
            .await
        {
            Ok(horsies_core::operations::sends::keyed::KeyedWorkflowRunRead::Found {
                workflow_run_id,
                end_kind,
                ..
            }) => Ok(Some(KeyedRun {
                run: definition.make_ref(workflow_run_id),
                end: end_kind.map(crate::mirror::run_end_kind_of_core),
            })),
            Ok(horsies_core::operations::sends::keyed::KeyedWorkflowRunRead::NoKeyRow) => Ok(None),
            Err(refusal) => Err(refusal_of(refusal)),
        }
    } else {
        let task = wire::registered_name(call, "definition", definition.name())
            .map_err(refusal_from_struct::<InfrastructureRefusal>)?;
        match client
            .shared
            .link
            .run::<TaskRunForKey>(TaskRunForKey {
                task,
                key: key_text,
            })
            .await
        {
            Ok(horsies_core::operations::sends::keyed::KeyedTaskRunRead::Found {
                task_run_id,
                end_kind,
                ..
            }) => Ok(Some(KeyedRun {
                run: definition.make_ref(task_run_id),
                end: end_kind.map(crate::mirror::run_end_kind_of_core),
            })),
            Ok(horsies_core::operations::sends::keyed::KeyedTaskRunRead::NoKeyRow) => Ok(None),
            Err(refusal) => Err(refusal_of(refusal)),
        }
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Change tokens, page arguments, waits
// ---------------------------------------------------------------------------------------------------------------------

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

fn page_asked_of(
    call: CallName,
    page: &PageRequest,
) -> Result<horsies_core::operations::reads::PageAsked, InvalidCall> {
    let size = horsies_core::operations::wire::families::reads::PageSize::new(page.size as usize)
        .map_err(|refused| {
        wire::invalid_call(
            call,
            crate::mirror::invalid_call_code_of_core(refused.invalid_call()),
            "page.size",
            refused.to_string(),
        )
    })?;
    let after = match &page.after {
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
                        crate::mirror::invalid_call_code_of_core(refused.invalid_call()),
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

pub(crate) async fn wait_change<In, T, E>(
    client: &Client,
    run: &WorkflowRunRef<In, T, E>,
    max_wait: std::time::Duration,
) -> Result<Seen<WorkflowRunState>, StateWaitError<WorkflowRunStateCode>> {
    use horsies_core::operations::reads::{StateChangeAnswer, WaitChange};

    let call = CallName::WaitChange;
    let expected = match expected_for(call, run.workflow_name()) {
        Ok(expected) => expected,
        Err(invalid) => return Err(StateWaitError::Refused(refusal_from_struct(invalid))),
    };
    let max_wait = match wire::max_wait(call, max_wait) {
        Ok(w) => w,
        Err(invalid) => return Err(StateWaitError::Refused(refusal_from_struct(invalid))),
    };
    match client
        .shared
        .link
        .run::<WaitChange>(WaitChange {
            run: run.id().to_core(),
            expected,
            max_wait,
        })
        .await
    {
        Ok(StateChangeAnswer::Changed(seen)) => Ok(Seen {
            value: crate::calls_workflow::state_of(&seen.value),
            token: change_token_of(seen.token),
            skipped: seen.skipped,
        }),
        Ok(StateChangeAnswer::TimedOut { state }) => {
            Err(StateWaitError::WaitTimedOut(WaitTimedOut {
                state: crate::mirror::workflow_run_state_code_of_core(state),
            }))
        }
        Err(refusal) => Err(StateWaitError::Refused(refusal_of(refusal))),
    }
}

pub(crate) async fn wait_change_after<In, T, E>(
    client: &Client,
    run: &WorkflowRunRef<In, T, E>,
    after: &ChangeToken,
    max_wait: std::time::Duration,
) -> Result<Seen<WorkflowRunState>, ChangeWaitError<WorkflowRunStateCode>> {
    use horsies_core::operations::reads::{StateChangeAnswer, WaitChangeAfter};

    let call = CallName::WaitChange;
    let expected = match expected_for(call, run.workflow_name()) {
        Ok(expected) => expected,
        Err(invalid) => return Err(ChangeWaitError::Refused(refusal_from_struct(invalid))),
    };
    let token = match core_change_token(call, after) {
        Ok(t) => t,
        Err(invalid) => return Err(ChangeWaitError::Refused(refusal_from_struct(invalid))),
    };
    let max_wait = match wire::max_wait(call, max_wait) {
        Ok(w) => w,
        Err(invalid) => return Err(ChangeWaitError::Refused(refusal_from_struct(invalid))),
    };
    match client
        .shared
        .link
        .run::<WaitChangeAfter>(WaitChangeAfter {
            run: run.id().to_core(),
            expected,
            after: token,
            max_wait,
        })
        .await
    {
        Ok(StateChangeAnswer::Changed(seen)) => Ok(Seen {
            value: crate::calls_workflow::state_of(&seen.value),
            token: change_token_of(seen.token),
            skipped: seen.skipped,
        }),
        Ok(StateChangeAnswer::TimedOut { state }) => {
            Err(ChangeWaitError::WaitTimedOut(WaitTimedOut {
                state: crate::mirror::workflow_run_state_code_of_core(state),
            }))
        }
        Err(refusal) => Err(change_wait_error_read(refusal)),
    }
}

fn change_wait_error_read<S>(
    refusal: horsies_core::refusal::Refusal,
) -> ChangeWaitError<S, ReadRefusal> {
    match crate::refusal_map::any_refusal(refusal) {
        crate::refusal_map::AnyRefusal::TokenOfAnotherRun(t) => {
            ChangeWaitError::TokenOfAnotherRun(t)
        }
        other => ChangeWaitError::Refused(crate::refusal_map::from_any(other)),
    }
}

fn change_wait_error_value<S>(
    refusal: horsies_core::refusal::Refusal,
) -> ChangeWaitError<S, ValueReadError> {
    match crate::refusal_map::any_refusal(refusal) {
        crate::refusal_map::AnyRefusal::TokenOfAnotherRun(t) => {
            ChangeWaitError::TokenOfAnotherRun(t)
        }
        other => ChangeWaitError::Refused(crate::refusal_map::from_any(other)),
    }
}

fn output_wait_error_of<S>(refusal: horsies_core::refusal::Refusal) -> OutputWaitError<S> {
    match crate::refusal_map::any_refusal(refusal) {
        crate::refusal_map::AnyRefusal::ValueErased(e) => OutputWaitError::ValueErased(e),
        other => OutputWaitError::Refused(crate::refusal_map::from_any(other)),
    }
}

pub(crate) async fn wait_published_task<In, T, E, V: Value>(
    client: &Client,
    run: &TaskRunRef<In, T, E>,
    value: PublishedValue<V>,
    max_wait: std::time::Duration,
) -> Result<Seen<V>, OutputWaitError<TaskRunStateCode>> {
    use horsies_core::operations::reads::{TaskPublishedWaitAnswer, WaitTaskPublished};

    let call = CallName::WaitPublished;
    let expected = match expected_for(call, run.task_name()) {
        Ok(expected) => expected,
        Err(invalid) => return Err(OutputWaitError::Refused(refusal_from_struct(invalid))),
    };
    let name = match wire::registered_name(call, "value", value.name()) {
        Ok(name) => name,
        Err(invalid) => return Err(OutputWaitError::Refused(refusal_from_struct(invalid))),
    };
    let max_wait = match wire::max_wait(call, max_wait) {
        Ok(w) => w,
        Err(invalid) => return Err(OutputWaitError::Refused(refusal_from_struct(invalid))),
    };
    match client
        .shared
        .link
        .run::<WaitTaskPublished>(WaitTaskPublished {
            run: run.id().to_core(),
            expected,
            value: name,
            max_wait,
        })
        .await
    {
        Ok(TaskPublishedWaitAnswer::Published(seen)) => Ok(Seen {
            value: decoded(
                call,
                |bytes| serde_json::from_slice::<V>(bytes).map_err(|cause| cause.to_string()),
                seen.value.as_bytes(),
            ),
            token: change_token_of(seen.token),
            skipped: seen.skipped,
        }),
        Ok(TaskPublishedWaitAnswer::TimedOut { last_state }) => {
            Err(OutputWaitError::WaitTimedOut(WaitTimedOut {
                state: crate::mirror::task_run_state_code_of_core(last_state),
            }))
        }
        Err(refusal) => Err(output_wait_error_of(refusal)),
    }
}

pub(crate) async fn wait_published_task_after<In, T, E, V: Value>(
    client: &Client,
    run: &TaskRunRef<In, T, E>,
    value: PublishedValue<V>,
    after: &ChangeToken,
    max_wait: std::time::Duration,
) -> Result<Seen<V>, ChangeWaitError<TaskRunStateCode, ValueReadError>> {
    use horsies_core::operations::reads::{TaskPublishedWaitAnswer, WaitTaskPublishedAfter};

    let call = CallName::WaitPublished;
    let expected = match expected_for(call, run.task_name()) {
        Ok(expected) => expected,
        Err(invalid) => {
            return Err(ChangeWaitError::Refused(ValueReadError::Refused(
                refusal_from_struct(invalid),
            )))
        }
    };
    let name = match wire::registered_name(call, "value", value.name()) {
        Ok(name) => name,
        Err(invalid) => {
            return Err(ChangeWaitError::Refused(ValueReadError::Refused(
                refusal_from_struct(invalid),
            )))
        }
    };
    let token = match core_change_token(call, after) {
        Ok(t) => t,
        Err(invalid) => {
            return Err(ChangeWaitError::Refused(ValueReadError::Refused(
                refusal_from_struct(invalid),
            )))
        }
    };
    let max_wait = match wire::max_wait(call, max_wait) {
        Ok(w) => w,
        Err(invalid) => {
            return Err(ChangeWaitError::Refused(ValueReadError::Refused(
                refusal_from_struct(invalid),
            )))
        }
    };
    match client
        .shared
        .link
        .run::<WaitTaskPublishedAfter>(WaitTaskPublishedAfter {
            run: run.id().to_core(),
            expected,
            value: name,
            after: token,
            max_wait,
        })
        .await
    {
        Ok(TaskPublishedWaitAnswer::Published(seen)) => Ok(Seen {
            value: decoded(
                call,
                |bytes| serde_json::from_slice::<V>(bytes).map_err(|cause| cause.to_string()),
                seen.value.as_bytes(),
            ),
            token: change_token_of(seen.token),
            skipped: seen.skipped,
        }),
        Ok(TaskPublishedWaitAnswer::TimedOut { last_state }) => {
            Err(ChangeWaitError::WaitTimedOut(WaitTimedOut {
                state: crate::mirror::task_run_state_code_of_core(last_state),
            }))
        }
        Err(refusal) => Err(change_wait_error_value(refusal)),
    }
}

pub(crate) async fn wait_published_workflow<In, T, E, V: Value>(
    client: &Client,
    run: &WorkflowRunRef<In, T, E>,
    value: PublishedValue<V>,
    max_wait: std::time::Duration,
) -> Result<Seen<V>, OutputWaitError<WorkflowRunStateCode>> {
    use horsies_core::operations::reads::{WaitWorkflowPublished, WorkflowPublishedWaitAnswer};

    let call = CallName::WaitPublished;
    let expected = match expected_for(call, run.workflow_name()) {
        Ok(expected) => expected,
        Err(invalid) => return Err(OutputWaitError::Refused(refusal_from_struct(invalid))),
    };
    let name = match wire::registered_name(call, "value", value.name()) {
        Ok(name) => name,
        Err(invalid) => return Err(OutputWaitError::Refused(refusal_from_struct(invalid))),
    };
    let max_wait = match wire::max_wait(call, max_wait) {
        Ok(w) => w,
        Err(invalid) => return Err(OutputWaitError::Refused(refusal_from_struct(invalid))),
    };
    match client
        .shared
        .link
        .run::<WaitWorkflowPublished>(WaitWorkflowPublished {
            run: run.id().to_core(),
            expected,
            value: name,
            max_wait,
        })
        .await
    {
        Ok(WorkflowPublishedWaitAnswer::Published(seen)) => Ok(Seen {
            value: decoded(
                call,
                |bytes| serde_json::from_slice::<V>(bytes).map_err(|cause| cause.to_string()),
                seen.value.as_bytes(),
            ),
            token: change_token_of(seen.token),
            skipped: seen.skipped,
        }),
        Ok(WorkflowPublishedWaitAnswer::TimedOut { state }) => {
            Err(OutputWaitError::WaitTimedOut(WaitTimedOut {
                state: crate::mirror::workflow_run_state_code_of_core(state),
            }))
        }
        Err(refusal) => Err(output_wait_error_of(refusal)),
    }
}

pub(crate) async fn wait_published_workflow_after<In, T, E, V: Value>(
    client: &Client,
    run: &WorkflowRunRef<In, T, E>,
    value: PublishedValue<V>,
    after: &ChangeToken,
    max_wait: std::time::Duration,
) -> Result<Seen<V>, ChangeWaitError<WorkflowRunStateCode, ValueReadError>> {
    use horsies_core::operations::reads::{
        WaitWorkflowPublishedAfter, WorkflowPublishedWaitAnswer,
    };

    let call = CallName::WaitPublished;
    let expected = match expected_for(call, run.workflow_name()) {
        Ok(expected) => expected,
        Err(invalid) => {
            return Err(ChangeWaitError::Refused(ValueReadError::Refused(
                refusal_from_struct(invalid),
            )))
        }
    };
    let name = match wire::registered_name(call, "value", value.name()) {
        Ok(name) => name,
        Err(invalid) => {
            return Err(ChangeWaitError::Refused(ValueReadError::Refused(
                refusal_from_struct(invalid),
            )))
        }
    };
    let token = match core_change_token(call, after) {
        Ok(t) => t,
        Err(invalid) => {
            return Err(ChangeWaitError::Refused(ValueReadError::Refused(
                refusal_from_struct(invalid),
            )))
        }
    };
    let max_wait = match wire::max_wait(call, max_wait) {
        Ok(w) => w,
        Err(invalid) => {
            return Err(ChangeWaitError::Refused(ValueReadError::Refused(
                refusal_from_struct(invalid),
            )))
        }
    };
    match client
        .shared
        .link
        .run::<WaitWorkflowPublishedAfter>(WaitWorkflowPublishedAfter {
            run: run.id().to_core(),
            expected,
            value: name,
            after: token,
            max_wait,
        })
        .await
    {
        Ok(WorkflowPublishedWaitAnswer::Published(seen)) => Ok(Seen {
            value: decoded(
                call,
                |bytes| serde_json::from_slice::<V>(bytes).map_err(|cause| cause.to_string()),
                seen.value.as_bytes(),
            ),
            token: change_token_of(seen.token),
            skipped: seen.skipped,
        }),
        Ok(WorkflowPublishedWaitAnswer::TimedOut { state }) => {
            Err(ChangeWaitError::WaitTimedOut(WaitTimedOut {
                state: crate::mirror::workflow_run_state_code_of_core(state),
            }))
        }
        Err(refusal) => Err(change_wait_error_value(refusal)),
    }
}

pub(crate) async fn wait_reply<R: Value>(
    client: &Client,
    sent: &SignalSent<R>,
    max_wait: std::time::Duration,
) -> Result<R, ReplyWaitError> {
    use horsies_core::operations::reads::{
        ReplyAnswer, ReplyNotComingCause as CoreCause, WaitReply,
    };

    let call = CallName::WaitReply;
    let max_wait = match wire::max_wait(call, max_wait) {
        Ok(w) => w,
        Err(invalid) => return Err(ReplyWaitError::Refused(refusal_from_struct(invalid))),
    };
    match client
        .shared
        .link
        .run::<WaitReply>(WaitReply {
            sent: sent.sent_ref(),
            max_wait,
        })
        .await
    {
        Ok(ReplyAnswer::Replied(plain)) => Ok(decoded(
            call,
            |bytes| serde_json::from_slice::<R>(bytes).map_err(|cause| cause.to_string()),
            plain.as_bytes(),
        )),
        Ok(ReplyAnswer::NotComing {
            cause,
            receiver_end,
        }) => Err(ReplyWaitError::ReplyNotComing(ReplyNotComing {
            cause: match cause {
                CoreCause::SignalNotConsumed => ReplyNotComingCause::SignalNotConsumed,
                CoreCause::ConsumedWithNoReply => ReplyNotComingCause::ConsumedWithNoReply,
            },
            receiver_end: crate::mirror::run_end_kind_of_core(receiver_end),
        })),
        Ok(ReplyAnswer::TimedOut { receiver_state }) => {
            Err(ReplyWaitError::WaitTimedOut(WaitTimedOut {
                state: crate::mirror::workflow_run_state_code_of_core(receiver_state),
            }))
        }
        Err(refusal) => match crate::refusal_map::any_refusal(refusal) {
            crate::refusal_map::AnyRefusal::ValueErased(e) => Err(ReplyWaitError::ValueErased(e)),
            other => Err(ReplyWaitError::Refused(crate::refusal_map::from_any(other))),
        },
    }
}

pub(crate) async fn wait_output<In, T, E>(
    client: &Client,
    run: &TaskRunRef<In, T, E>,
    after: Option<OutputPosition>,
    max_wait: std::time::Duration,
) -> Result<OutputRead, OutputWaitError> {
    use horsies_core::operations::reads::{
        OutputChunkData, OutputPosition as CorePos, OutputStart, OutputWaitAnswer, WaitOutput,
    };

    let call = CallName::WaitOutput;
    let expected = match expected_for(call, run.task_name()) {
        Ok(expected) => expected,
        Err(invalid) => return Err(OutputWaitError::Refused(refusal_from_struct(invalid))),
    };
    let start = match after {
        None => OutputStart::Beginning,
        Some(pos) => {
            let attempt = match i16::try_from(pos.attempt) {
                Ok(a) if a >= 1 => a,
                _ => {
                    return Err(OutputWaitError::Refused(refusal_from_struct(
                        wire::invalid_call(
                            call,
                            InvalidCallCode::CountOutOfRange,
                            "after.attempt",
                            format!("attempt {} is outside 1..=32767", pos.attempt),
                        ),
                    )))
                }
            };
            let Ok(number) = i32::try_from(pos.number) else {
                return Err(OutputWaitError::Refused(refusal_from_struct(
                    wire::invalid_call(
                        call,
                        InvalidCallCode::CountOutOfRange,
                        "after.number",
                        format!("chunk number {} exceeds i32::MAX", pos.number),
                    ),
                )));
            };
            OutputStart::After(CorePos { attempt, number })
        }
    };
    let max_wait = match wire::max_wait(call, max_wait) {
        Ok(w) => w,
        Err(invalid) => return Err(OutputWaitError::Refused(refusal_from_struct(invalid))),
    };
    match client
        .shared
        .link
        .run::<WaitOutput>(WaitOutput {
            run: run.id().to_core(),
            expected,
            after: start,
            max_wait,
        })
        .await
    {
        Ok(OutputWaitAnswer::Chunks {
            attempt,
            chunks,
            end_marker,
            ..
        }) => {
            let mut out = Vec::with_capacity(chunks.len());
            for row in chunks {
                match row.data {
                    OutputChunkData::Decoded(data) => {
                        out.push(OutputChunk {
                            number: crate::link::narrowed::<_, u32>("calls_reads.rs", row.seq),
                            data,
                        });
                    }
                    OutputChunkData::Erased(erased) => {
                        return Err(OutputWaitError::ValueErased(ValueErased {
                            subject: RefusalSubject {
                                call: CallName::WaitOutput,
                                target: Some(RefusalTarget::Run(RunId::Task(run.id().clone()))),
                            },
                            detail: erased.to_string(),
                        }));
                    }
                    OutputChunkData::EndMarker => {}
                }
            }
            Ok(OutputRead::Chunks {
                attempt: crate::link::narrowed::<_, u32>("calls_reads.rs", attempt),
                chunks: out,
                end_marker: end_marker.and_then(|n| u32::try_from(n).ok()),
            })
        }
        Ok(OutputWaitAnswer::Done(end)) => Ok(OutputRead::Done {
            end: crate::mirror::run_end_kind_of_core(end.outcome),
        }),
        Ok(OutputWaitAnswer::TimedOut { last_state }) => {
            Err(OutputWaitError::WaitTimedOut(WaitTimedOut {
                state: crate::mirror::task_run_state_code_of_core(last_state),
            }))
        }
        Err(refusal) => Err(output_wait_error_of(refusal)),
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// attempts, steps, step, end_hooks, step_end_hooks, history
// ---------------------------------------------------------------------------------------------------------------------

pub(crate) async fn attempts<In, T, E>(
    client: &Client,
    run: &TaskRunRef<In, T, E>,
) -> Result<Vec<AttemptFacts>, ReadRefusal> {
    use horsies_core::catalog::EndedBy as CoreEndedBy;
    use horsies_core::operations::reads::{
        DecodedValue, ReadAttempts, TaskAttemptEntryStatus, TaskRunEndCause as CoreEndCause,
    };

    let call = CallName::Attempts;
    let expected = match expected_for(call, run.task_name()) {
        Ok(expected) => expected,
        Err(invalid) => return Err(refusal_from_struct(invalid)),
    };
    let read = client
        .shared
        .link
        .run::<ReadAttempts>(ReadAttempts {
            run: run.id().to_core(),
            expected,
        })
        .await
        .map_err(refusal_of::<ReadRefusal>)?;

    Ok(read
        .attempts
        .into_iter()
        .map(|entry| {
            let ended_how = entry.ended_how.map(crate::mirror::built_in_code_of_core);
            let exit_kind = entry
                .exit_kind
                .map(crate::mirror::child_process_exit_kind_of_core);
            let worker_id = entry.worker_id.unwrap_or_else(|| {
                crate::link::defect(
                    "attempts".to_owned(),
                    "an attempt named no worker".to_owned(),
                )
            });
            let claimed_at = entry.claimed_at.unwrap_or_else(|| {
                crate::link::defect(
                    "attempts".to_owned(),
                    "an attempt named no claim time".to_owned(),
                )
            });
            let began_at = match &entry.status {
                TaskAttemptEntryStatus::Live(_) => entry.began_at,
                TaskAttemptEntryStatus::ReleasedAtDrain => {
                    Some(entry.began_at.unwrap_or_else(|| {
                        crate::link::defect(
                            "attempts".to_owned(),
                            "a drain release named no begin time".to_owned(),
                        )
                    }))
                }
                TaskAttemptEntryStatus::Superseded | TaskAttemptEntryStatus::Final(_) => {
                    Some(entry.began_at.unwrap_or_else(|| {
                        crate::link::defect(
                            "attempts".to_owned(),
                            "an ended attempt named no begin time".to_owned(),
                        )
                    }))
                }
            };
            let end = match entry.status {
                TaskAttemptEntryStatus::Live(_) => None,
                TaskAttemptEntryStatus::ReleasedAtDrain => {
                    let released_at = entry.ended_at.unwrap_or_else(|| {
                        crate::link::defect(
                            "attempts".to_owned(),
                            "a drain release named no release time".to_owned(),
                        )
                    });
                    Some(AttemptEnd::ReleasedAtDrain { released_at })
                }
                TaskAttemptEntryStatus::Superseded | TaskAttemptEntryStatus::Final(_) => {
                    let ended_at = entry.ended_at.unwrap_or_else(|| {
                        crate::link::defect(
                            "attempts".to_owned(),
                            "ended attempt record is missing ended_at".to_owned(),
                        )
                    });
                    match entry.cause {
                        CoreEndCause::NoCause => Some(AttemptEnd::Completed { ended_at }),
                        CoreEndCause::DeclaredError(code) => {
                            let data_bytes = match entry.error_data {
                                Some(DecodedValue::Decoded(bytes)) => bytes,
                                Some(DecodedValue::Erased(_)) | None => Vec::new(),
                            };
                            let size_bytes = data_bytes.len() as u64;
                            Some(AttemptEnd::Failed {
                                error: EncodedError {
                                    code: code.code.as_str().to_owned(),
                                    data: EncodedValue {
                                        text: String::from_utf8_lossy(&data_bytes).into_owned(),
                                        size_bytes,
                                    },
                                },
                                ended_at,
                            })
                        }
                        CoreEndCause::BuiltIn(code) => Some(AttemptEnd::EndedByHorsies {
                            code: crate::mirror::built_in_code_of_core(code),
                            ended_by: match entry.ended_by {
                                Some(CoreEndedBy::Worker) => EndedBy::Worker,
                                Some(CoreEndedBy::Recovery) | None => EndedBy::Recovery,
                            },
                            ended_at,
                        }),
                        CoreEndCause::Cancel(cause) => Some(AttemptEnd::Cancelled {
                            cause: crate::mirror::cancel_cause_of_core(cause),
                            ended_at,
                            ended_how,
                            exit_kind,
                            exit_value: entry.exit_value,
                        }),
                        CoreEndCause::StoppedAtStopRequest => Some(AttemptEnd::Cancelled {
                            cause: CancelCause::TaskRunCancelledByOperator,
                            ended_at,
                            ended_how,
                            exit_kind,
                            exit_value: entry.exit_value,
                        }),
                        CoreEndCause::Deadline(_) => Some(AttemptEnd::EndedByHorsies {
                            code: ended_how.unwrap_or(BuiltInCode::TaskTimeout),
                            ended_by: match entry.ended_by {
                                Some(CoreEndedBy::Worker) => EndedBy::Worker,
                                Some(CoreEndedBy::Recovery) | None => EndedBy::Recovery,
                            },
                            ended_at,
                        }),
                    }
                }
            };
            AttemptFacts {
                number: crate::link::narrowed::<_, u32>("calls_reads.rs", entry.attempt),
                worker: WorkerId::of_core(horsies_core::text_forms::WorkerIdText(worker_id)),
                claims: crate::link::narrowed::<_, u32>("calls_reads.rs", entry.claims),
                claimed_at,
                began_at,
                ended_how,
                exit_kind,
                exit_value: entry.exit_value,
                end,
            }
        })
        .collect())
}

fn step_facts_of(
    step: &horsies_core::operations::reads::public_state::PublicWorkflowStep,
) -> StepFacts {
    use horsies_core::operations::reads::{WorkflowStepKind, WorkflowStepState};

    let state = match step.state {
        WorkflowStepState::Pending => StepStateCode::Pending,
        WorkflowStepState::Ready => StepStateCode::Ready,
        WorkflowStepState::Started => StepStateCode::Started,
        WorkflowStepState::Succeeded => StepStateCode::Succeeded,
        WorkflowStepState::Failed => StepStateCode::Failed,
        WorkflowStepState::Skipped => StepStateCode::Skipped,
        WorkflowStepState::Cancelled => StepStateCode::Cancelled,
        WorkflowStepState::Released => StepStateCode::Released,
    };
    let kind = match step.kind {
        WorkflowStepKind::QueuedTask => StepKind::Task,
        WorkflowStepKind::InlineTask => StepKind::InlineTask,
        WorkflowStepKind::DatabaseTask => StepKind::DatabaseStep,
        WorkflowStepKind::ChildWorkflow => StepKind::Child,
        WorkflowStepKind::Sleep => StepKind::Sleep,
        WorkflowStepKind::SignalWait => StepKind::SignalWait,
        WorkflowStepKind::RecordedCommand => StepKind::RecordedCommand,
        WorkflowStepKind::PublishedValue => StepKind::PublishedValue,
        WorkflowStepKind::RecordedValue => StepKind::RecordedValue,
        WorkflowStepKind::SignalReply => StepKind::Reply,
        WorkflowStepKind::RecordedRead => StepKind::RecordedRead,
        WorkflowStepKind::SignalOrStart => StepKind::SignalOrStart,
        WorkflowStepKind::WaitForFirst => StepKind::WaitForFirst,
        WorkflowStepKind::WaitForAll => StepKind::WaitForAll,
        WorkflowStepKind::StopSteps => StepKind::StopSteps,
        WorkflowStepKind::Signal => StepKind::Signal,
        WorkflowStepKind::Join => StepKind::Join,
        WorkflowStepKind::Send => StepKind::Send,
        WorkflowStepKind::Start => StepKind::Start,
    };
    let run = if let Some(id) = step.task_run_id {
        Some(RunId::Task(TaskRunId::of_core(
            horsies_core::refusal::TaskRunId::new(id),
        )))
    } else if let Some(id) = step.child_workflow_run_id {
        Some(RunId::Workflow(WorkflowRunId::of_core(
            horsies_core::refusal::WorkflowRunId::new(id),
        )))
    } else {
        step.target_workflow_run_id.map(|id| {
            RunId::Workflow(WorkflowRunId::of_core(
                horsies_core::refusal::WorkflowRunId::new(id),
            ))
        })
    };
    StepFacts {
        number: crate::link::narrowed::<_, u32>("calls_reads.rs", step.step_seq),
        state,
        node: step.node_id.clone(),
        kind,
        run,
        recorded_at: step.recorded_at,
        end: step.end.map(crate::mirror::run_end_kind_of_core),
    }
}

pub(crate) async fn steps<In, T, E>(
    client: &Client,
    run: &WorkflowRunRef<In, T, E>,
    page: PageRequest,
) -> Result<Page<StepFacts>, StepsReadError> {
    use horsies_core::operations::reads::ReadSteps;

    let call = CallName::Steps;
    let expected = match expected_for(call, run.workflow_name()) {
        Ok(expected) => expected,
        Err(invalid) => return Err(StepsReadError::Refused(refusal_from_struct(invalid))),
    };
    let page = match page_asked_of(call, &page) {
        Ok(page) => page,
        Err(invalid) => return Err(StepsReadError::Refused(refusal_from_struct(invalid))),
    };
    match client
        .shared
        .link
        .run::<ReadSteps>(ReadSteps {
            run: run.id().to_core(),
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

fn step_value_erased(run: &WorkflowRunId, detail: String) -> ValueErased {
    ValueErased {
        subject: RefusalSubject {
            call: CallName::Step,
            target: Some(RefusalTarget::Run(RunId::Workflow(run.clone()))),
        },
        detail,
    }
}

pub(crate) fn decode_task_step_outcome<In, T, E>(
    codec: RefCodec<In, T, E>,
    run_id: &WorkflowRunId,
    step: &horsies_core::operations::reads::public_state::PublicWorkflowStep,
) -> Result<Option<crate::context::NodeOutcome<T, E>>, ValueErased> {
    use crate::context::NodeOutcome;
    use horsies_core::operations::reads::public_state::PublicStepOutcome;
    use horsies_core::operations::reads::{DecodedValue, StepFailureCode};

    let Some(outcome) = step.outcome.as_ref() else {
        return Ok(None);
    };
    let ended_at = step.ended_at.unwrap_or(step.recorded_at);
    let mapped = match outcome {
        PublicStepOutcome::Succeeded {
            value: DecodedValue::Decoded(bytes),
        } => NodeOutcome::Completed(decoded(CallName::Step, codec.value, bytes)),
        PublicStepOutcome::Succeeded {
            value: DecodedValue::Erased(erased),
        } => return Err(step_value_erased(run_id, erased.to_string())),
        PublicStepOutcome::Failed {
            data: Some(DecodedValue::Decoded(bytes)),
            ..
        } => {
            let text = std::str::from_utf8(bytes).unwrap_or_else(|cause| {
                crate::link::defect(
                    "step".to_owned(),
                    format!("stored step error data is not UTF-8: {cause}"),
                )
            });
            let err = (codec.error)(text).unwrap_or_else(|cause| {
                crate::link::defect(
                    "step".to_owned(),
                    format!("stored step error does not decode: {cause}"),
                )
            });
            NodeOutcome::Failed(err)
        }
        PublicStepOutcome::Failed {
            data: Some(DecodedValue::Erased(erased)),
            ..
        } => return Err(step_value_erased(run_id, erased.to_string())),
        PublicStepOutcome::Failed { data: None, .. } => crate::link::defect(
            "step".to_owned(),
            "declared task step error holds no data".to_owned(),
        ),
        PublicStepOutcome::SystemFailure { code, message } => {
            let code = match code {
                StepFailureCode::BuiltIn(c) => {
                    FailureCode::BuiltIn(crate::mirror::built_in_code_of_core(*c))
                }
                StepFailureCode::Workflow(c) => {
                    FailureCode::Workflow(crate::mirror::workflow_failure_cause_of_core(*c))
                }
            };
            NodeOutcome::SystemFailure(SystemFailure {
                code,
                detail: message.clone().unwrap_or_default(),
                ended_at,
            })
        }
        PublicStepOutcome::Cancelled { cause } => NodeOutcome::Cancelled(Cancelled {
            cause: crate::mirror::cancel_cause_of_core(*cause),
            ended_at,
        }),
        PublicStepOutcome::DeadlinePassed { cause } => {
            NodeOutcome::DeadlinePassed(DeadlinePassed {
                cause: crate::mirror::deadline_cause_of_core(*cause),
                ended_at,
            })
        }
        PublicStepOutcome::NodeSkipped { node } => {
            NodeOutcome::NodeSkipped(NodeSkipped::of_node(node.clone()))
        }
        PublicStepOutcome::SignalConsumed { .. }
        | PublicStepOutcome::EndJoinNotMet { .. }
        | PublicStepOutcome::EndJoinNotMetErased { .. }
        | PublicStepOutcome::ChildStepReleased { .. } => crate::link::defect(
            "step".to_owned(),
            format!("task step returned unexpected outcome {outcome:?}"),
        ),
    };
    Ok(Some(mapped))
}

pub(crate) fn decode_workflow_step_outcome<In, T, E>(
    codec: RefCodec<In, T, E>,
    run_id: &WorkflowRunId,
    step: &horsies_core::operations::reads::public_state::PublicWorkflowStep,
) -> Result<Option<StepOutcome<T, E>>, ValueErased> {
    use horsies_core::operations::reads::public_state::PublicStepOutcome;
    use horsies_core::operations::reads::{DecodedValue, StepFailureCode};

    let Some(outcome) = step.outcome.as_ref() else {
        return Ok(None);
    };
    let ended_at = step.ended_at.unwrap_or(step.recorded_at);
    let mapped = match outcome {
        PublicStepOutcome::Succeeded {
            value: DecodedValue::Decoded(bytes),
        } => StepOutcome::Completed(decoded(CallName::Step, codec.value, bytes)),
        PublicStepOutcome::Succeeded {
            value: DecodedValue::Erased(erased),
        } => return Err(step_value_erased(run_id, erased.to_string())),
        PublicStepOutcome::Failed {
            data: Some(DecodedValue::Decoded(bytes)),
            ..
        } => {
            let text = std::str::from_utf8(bytes).unwrap_or_else(|cause| {
                crate::link::defect(
                    "step".to_owned(),
                    format!("stored child step error data is not UTF-8: {cause}"),
                )
            });
            let err = (codec.error)(text).unwrap_or_else(|cause| {
                crate::link::defect(
                    "step".to_owned(),
                    format!("stored child step error does not decode: {cause}"),
                )
            });
            StepOutcome::Failed(err)
        }
        PublicStepOutcome::Failed {
            data: Some(DecodedValue::Erased(erased)),
            ..
        } => return Err(step_value_erased(run_id, erased.to_string())),
        PublicStepOutcome::Failed { data: None, .. } => crate::link::defect(
            "step".to_owned(),
            "declared workflow step error holds no data".to_owned(),
        ),
        PublicStepOutcome::SystemFailure { code, message } => {
            let code = match code {
                StepFailureCode::BuiltIn(c) => {
                    FailureCode::BuiltIn(crate::mirror::built_in_code_of_core(*c))
                }
                StepFailureCode::Workflow(c) => {
                    FailureCode::Workflow(crate::mirror::workflow_failure_cause_of_core(*c))
                }
            };
            StepOutcome::SystemFailure(SystemFailure {
                code,
                detail: message.clone().unwrap_or_default(),
                ended_at,
            })
        }
        PublicStepOutcome::Cancelled { cause } => StepOutcome::Cancelled(Cancelled {
            cause: crate::mirror::cancel_cause_of_core(*cause),
            ended_at,
        }),
        PublicStepOutcome::DeadlinePassed { cause } => {
            StepOutcome::DeadlinePassed(DeadlinePassed {
                cause: crate::mirror::deadline_cause_of_core(*cause),
                ended_at,
            })
        }
        PublicStepOutcome::EndJoinNotMet {
            not_completed,
            total,
        } => StepOutcome::EndJoinNotMet(EndJoinNotMet {
            not_completed: not_completed.clone(),
            total: *total,
            ended_at,
        }),
        PublicStepOutcome::EndJoinNotMetErased { erased } => {
            return Err(step_value_erased(run_id, erased.to_string()));
        }
        PublicStepOutcome::NodeSkipped { node } => {
            StepOutcome::NodeSkipped(NodeSkipped::of_node(node.clone()))
        }
        PublicStepOutcome::ChildStepReleased { child, released_at } => {
            StepOutcome::ChildStepReleased {
                child: WorkflowRunId::of_core(horsies_core::refusal::WorkflowRunId::new(*child)),
                released_at: *released_at,
            }
        }
        PublicStepOutcome::SignalConsumed { .. } => crate::link::defect(
            "step".to_owned(),
            format!("workflow step returned unexpected outcome {outcome:?}"),
        ),
    };
    Ok(Some(mapped))
}

pub(crate) async fn step<In, T, E, R: RunRef>(
    client: &Client,
    run: &WorkflowRunRef<In, T, E>,
    address: StepAddress,
    definition: crate::definitions::DefinitionRef<R>,
) -> Result<StepState<R::StepOutcome>, StepReadError> {
    use horsies_core::operations::reads::ReadStep;
    use horsies_core::operations::wire::families::reads::StepDefinition;

    let call = CallName::Step;
    let expected = match expected_for(call, run.workflow_name()) {
        Ok(expected) => expected,
        Err(invalid) => {
            return Err(StepReadError::Refused(ValueReadError::Refused(
                refusal_from_struct(invalid),
            )))
        }
    };
    let step_addr = match step_address_of(call, address) {
        Ok(addr) => addr,
        Err(invalid) => {
            return Err(StepReadError::Refused(ValueReadError::Refused(
                refusal_from_struct(invalid),
            )))
        }
    };
    let def_name = match wire::registered_name(call, "definition", definition.name()) {
        Ok(name) => name,
        Err(invalid) => {
            return Err(StepReadError::Refused(ValueReadError::Refused(
                refusal_from_struct(invalid),
            )))
        }
    };
    let step_def = if definition.is_workflow() {
        StepDefinition::workflow(def_name)
    } else {
        StepDefinition::task(def_name)
    };
    match client
        .shared
        .link
        .run::<ReadStep>(ReadStep {
            run: run.id().to_core(),
            expected,
            step: step_addr,
            definition: step_def,
        })
        .await
    {
        Ok(public_step) => {
            let facts = step_facts_of(&public_step);
            let dummy = definition.make_ref(uuid::Uuid::nil());
            let outcome = match dummy.decode_step_outcome(run.id(), &public_step) {
                Ok(outcome) => outcome,
                Err(erased) => {
                    return Err(StepReadError::Refused(ValueReadError::ValueErased(erased)));
                }
            };
            Ok(StepState { facts, outcome })
        }
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

fn end_hooks_of(answer: horsies_core::operations::reads::EndHooksAnswer) -> EndHooks {
    use horsies_core::operations::reads::EndHooksAnswer;
    match answer {
        EndHooksAnswer::SubjectNotEnded => EndHooks::SubjectNotEnded,
        EndHooksAnswer::Started(runs) => EndHooks::Started(
            runs.into_iter()
                .map(|hook_run| match hook_run {
                    horsies_core::operations::reads::HookRun::Task(id) => RunId::Task(
                        TaskRunId::of_core(horsies_core::refusal::TaskRunId::new(id)),
                    ),
                    horsies_core::operations::reads::HookRun::Workflow(id) => RunId::Workflow(
                        WorkflowRunId::of_core(horsies_core::refusal::WorkflowRunId::new(id)),
                    ),
                })
                .collect(),
        ),
    }
}

pub(crate) async fn end_hooks<In, T, E>(
    client: &Client,
    run: &WorkflowRunRef<In, T, E>,
) -> Result<EndHooks, ReadRefusal> {
    use horsies_core::operations::reads::ReadRunEndHooks;

    let call = CallName::EndHooks;
    let expected = match expected_for(call, run.workflow_name()) {
        Ok(expected) => expected,
        Err(invalid) => return Err(refusal_from_struct(invalid)),
    };
    match client
        .shared
        .link
        .run::<ReadRunEndHooks>(ReadRunEndHooks {
            run: run.id().to_core(),
            expected,
        })
        .await
    {
        Ok(answer) => Ok(end_hooks_of(answer)),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

pub(crate) async fn step_end_hooks<In, T, E>(
    client: &Client,
    run: &WorkflowRunRef<In, T, E>,
    address: StepAddress,
) -> Result<EndHooks, StepReadError<ReadRefusal>> {
    use horsies_core::operations::reads::ReadStepEndHooks;

    let call = CallName::EndHooks;
    let expected = match expected_for(call, run.workflow_name()) {
        Ok(expected) => expected,
        Err(invalid) => return Err(StepReadError::Refused(refusal_from_struct(invalid))),
    };
    let step_addr = match step_address_of(call, address) {
        Ok(addr) => addr,
        Err(invalid) => return Err(StepReadError::Refused(refusal_from_struct(invalid))),
    };
    match client
        .shared
        .link
        .run::<ReadStepEndHooks>(ReadStepEndHooks {
            run: run.id().to_core(),
            expected,
            step: step_addr,
        })
        .await
    {
        Ok(answer) => Ok(end_hooks_of(answer)),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

pub(crate) async fn history<In, T, E>(
    client: &Client,
    run: &WorkflowRunRef<In, T, E>,
    page: PageRequest,
) -> Result<Page<(chrono::DateTime<chrono::Utc>, WorkflowRunEvent)>, ReadRefusal> {
    use horsies_core::operations::reads::ReadHistory;

    let call = CallName::History;
    let expected = match expected_for(call, run.workflow_name()) {
        Ok(expected) => expected,
        Err(invalid) => return Err(refusal_from_struct(invalid)),
    };
    let page = match page_asked_of(call, &page) {
        Ok(page) => page,
        Err(invalid) => return Err(refusal_from_struct(invalid)),
    };
    match client
        .shared
        .link
        .run::<ReadHistory>(ReadHistory {
            run: run.id().to_core(),
            expected,
            page,
        })
        .await
    {
        Ok(page) => Ok(Page {
            items: page
                .items
                .into_iter()
                .map(|item| {
                    (
                        item.at,
                        crate::events_map::workflow_run_event_of_notice(&item.notice),
                    )
                })
                .collect(),
            next_page: page.next.as_ref().map(PageCursor::of_core),
        }),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}
