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
