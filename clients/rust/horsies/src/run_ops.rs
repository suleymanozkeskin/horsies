//! What the client does with a run ref of each kind. The traits are supertraits of the public sealed traits
//! [`RunRef`](crate::RunRef) and [`Repeatable`](crate::Repeatable): they live in a private module, so no program names
//! them, and a generic call of the client (`wait<R: RunRef>`) reaches the code of its kind through them.

use std::time::Duration;

use crate::calls::BoxedCall;
use crate::client::{Client, ClientShared};
use crate::code_sets::*;
use crate::definitions::{HorsiesError, NoError, PublishedValue, Value};
use crate::outcomes::{StepError, CommandApplied, CommandError, PublishedAnswer, PublishedWaitAnswer, WaitAnswer, WaitError};
use crate::reasons::*;
use crate::refusal_map::FromAnyRefusal;
use crate::runs::*;
use crate::{commands, reads};

/// A stored error, read from its code and its data text. A declared error type reads its data (the code is inside the
/// stored form of the enum); [`EncodedError`] keeps both as they are.
pub trait StoredError: Sized {
    fn read_stored(code: &str, data: &str) -> Result<Self, String>;
}

impl<E: HorsiesError> StoredError for E {
    fn read_stored(_code: &str, data: &str) -> Result<E, String> {
        serde_json::from_str(data).map_err(|cause| cause.to_string())
    }
}

impl StoredError for EncodedError {
    fn read_stored(code: &str, data: &str) -> Result<EncodedError, String> {
        match serde_json::value::RawValue::from_string(data.to_owned()) {
            Ok(_) => Ok(EncodedError {
                code: code.to_owned(),
                data: EncodedValue { text: data.to_owned(), size_bytes: data.len() as u64 },
            }),
            Err(cause) => Err(cause.to_string()),
        }
    }
}

/// A stored value, read from its bytes. Every `Deserialize` type reads as JSON; [`EncodedValue`] keeps the text.
pub(crate) fn read_stored_value<V: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<V, String> {
    serde_json::from_slice(bytes).map_err(|cause| cause.to_string())
}

/// A step that a workflow run read names: a 1-based step number of a durable function, or a node id of a graph.
pub enum StepAddress {
    Number(u32),
    Node(String),
}

/// How a step read names a step of its kind (`WorkflowRef::Step`).
pub trait IntoStepAddress {
    fn into_address(self) -> StepAddress;
}

impl IntoStepAddress for u32 {
    fn into_address(self) -> StepAddress {
        StepAddress::Number(self)
    }
}

impl IntoStepAddress for String {
    fn into_address(self) -> StepAddress {
        StepAddress::Node(self)
    }
}

/// A stored value of a step or a child that the core erased (its key was destroyed).
#[derive(Debug, Clone, Copy)]
pub struct StepValueErased;

/// The code of a run ref that depends on its kind (a task run, a durable-function run, a graph run). The `Ops…`
/// types equal the types of [`RunRef`](crate::RunRef) (the bounds of `RunRef` say so), so a generic call of the client
/// answers the types of the ref.
pub trait RunOps: Sized {
    type OpsIn;
    type OpsOut;
    type OpsFail;
    type OpsEnd;
    type OpsCode: Copy;
    type OpsState;
    type OpsHow: Send;
    type OpsCancel: FromAnyRefusal;
    type OpsStep;

    /// The name of the definition that the ref names; empty for a ref made by `of_id`.
    fn definition_name(&self) -> &str;
    /// The version of the workflow that the ref names; `None` for a task run and for a ref made by `of_id`.
    fn definition_version(&self) -> Option<u16>;
    /// The id of the run.
    fn to_run_id(&self) -> RunId;
    /// A ref of the same definition for the run `id`.
    fn with_run(&self, id: &RunId) -> Self;

    fn wait<'a>(
        shared: &'a ClientShared,
        run: &'a Self,
        max_wait: Duration,
    ) -> BoxedCall<'a, Result<WaitAnswer<Self::OpsOut, Self::OpsCode>, WaitError<Self::OpsFail, Self::OpsEnd>>>;
    fn state<'a>(shared: &'a ClientShared, run: &'a Self) -> BoxedCall<'a, Result<Self::OpsState, ReadReason>>;
    fn input<'a>(shared: &'a ClientShared, run: &'a Self) -> BoxedCall<'a, Result<Self::OpsIn, ValueReadReason>>;
    fn published<'a, V: Value>(
        shared: &'a ClientShared,
        run: &'a Self,
        value: PublishedValue<V>,
    ) -> BoxedCall<'a, Result<PublishedAnswer<V>, PublishedReadReason>>;
    fn wait_published<'a, V: Value>(
        shared: &'a ClientShared,
        run: &'a Self,
        value: PublishedValue<V>,
        max_wait: Duration,
    ) -> BoxedCall<'a, Result<PublishedWaitAnswer<V, Self::OpsCode>, PublishedWaitReason>>;
    fn wait_published_after<'a, V: Value>(
        shared: &'a ClientShared,
        run: &'a Self,
        value: PublishedValue<V>,
        after: &'a ChangeToken,
        max_wait: Duration,
    ) -> BoxedCall<'a, Result<PublishedWaitAnswer<V, Self::OpsCode>, PublishedWaitAfterReason>>;
    fn cancel<'a>(
        shared: &'a ClientShared,
        run: &'a Self,
        how: Self::OpsHow,
        reason: &'a str,
    ) -> BoxedCall<'a, Result<CommandApplied, CommandError<Self::OpsCancel>>>;
    /// The outcome that a step of this kind of run has in a step read. `None`: the step has no outcome yet.
    fn step_outcome(
        step: &horsies_core::operations::reads::public_state::PublicWorkflowStep,
    ) -> Result<Option<Self::OpsStep>, StepValueErased>;
}

/// `Client::repeat` of a lost call: `O` is the outcome of the repeat.
pub trait RepeatOps<O>: Sized {
    fn repeat_with<'a>(self, client: &'a Client) -> BoxedCall<'a, O>
    where
        Self: 'a;
}

/// `RunOps` for one kind of ref. `task`/`workflow`: the functions of `reads` and `commands` of the kind.
macro_rules! run_ops_impl {
    (
        $ref:ident < $($param:ident),* >,
        bounds: [$($bound:tt)*],
        name: $name:ident,
        version: $version:expr,
        in: $in:ty, out: $out:ty, fail: $fail:ty, end: $end:ty, code: $code:ty, state: $state:ty,
        how: $how:ty, cancel: $cancel:ty, step: $step:ty,
        wait: $wait:expr, state_fn: $state_fn:expr, input: $input:expr,
        published: $published:expr, wait_published: $wait_published:expr, wait_published_after: $wait_after:expr,
        cancel_fn: $cancel_fn:expr, step_outcome: $step_outcome:expr
    ) => {
        impl<$($param),*> RunOps for $ref<$($param),*> where $($bound)* {
            type OpsIn = $in;
            type OpsOut = $out;
            type OpsFail = $fail;
            type OpsEnd = $end;
            type OpsCode = $code;
            type OpsState = $state;
            type OpsHow = $how;
            type OpsCancel = $cancel;
            type OpsStep = $step;

            fn definition_name(&self) -> &str {
                self.$name()
            }
            fn definition_version(&self) -> Option<u16> {
                $version(self)
            }
            fn to_run_id(&self) -> RunId {
                self.run_id()
            }
            fn with_run(&self, id: &RunId) -> Self {
                self.with_run_id(id)
            }
            fn wait<'a>(shared: &'a ClientShared, run: &'a Self, max_wait: Duration)
                -> BoxedCall<'a, Result<WaitAnswer<$out, $code>, WaitError<$fail, $end>>> {
                Box::pin($wait(shared, run.id(), run.$name(), max_wait))
            }
            fn state<'a>(shared: &'a ClientShared, run: &'a Self) -> BoxedCall<'a, Result<$state, ReadReason>> {
                Box::pin($state_fn(shared, run.id(), run.$name()))
            }
            fn input<'a>(shared: &'a ClientShared, run: &'a Self) -> BoxedCall<'a, Result<$in, ValueReadReason>> {
                Box::pin($input(shared, run.id(), run.$name()))
            }
            fn published<'a, V: Value>(shared: &'a ClientShared, run: &'a Self, value: PublishedValue<V>)
                -> BoxedCall<'a, Result<PublishedAnswer<V>, PublishedReadReason>> {
                Box::pin($published(shared, run.id(), run.$name(), value))
            }
            fn wait_published<'a, V: Value>(shared: &'a ClientShared, run: &'a Self, value: PublishedValue<V>, max_wait: Duration)
                -> BoxedCall<'a, Result<PublishedWaitAnswer<V, $code>, PublishedWaitReason>> {
                Box::pin($wait_published(shared, run.id(), run.$name(), value, max_wait))
            }
            fn wait_published_after<'a, V: Value>(shared: &'a ClientShared, run: &'a Self, value: PublishedValue<V>, after: &'a ChangeToken, max_wait: Duration)
                -> BoxedCall<'a, Result<PublishedWaitAnswer<V, $code>, PublishedWaitAfterReason>> {
                Box::pin($wait_after(shared, run.id(), run.$name(), value, after, max_wait))
            }
            fn cancel<'a>(shared: &'a ClientShared, run: &'a Self, how: $how, reason: &'a str)
                -> BoxedCall<'a, Result<CommandApplied, CommandError<$cancel>>> {
                Box::pin($cancel_fn(shared, run.id(), run.$name(), how, reason))
            }
            fn step_outcome(step: &horsies_core::operations::reads::public_state::PublicWorkflowStep)
                -> Result<Option<$step>, StepValueErased> {
                $step_outcome(step)
            }
        }
    };
}

run_ops_impl!(
    TaskRunRef<In, T, E>,
    bounds: [In: serde::de::DeserializeOwned, T: serde::de::DeserializeOwned, E: StoredError],
    name: task_name,
    version: |_: &Self| None,
    in: In, out: T, fail: E, end: TaskRunEndReason, code: TaskRunStateCode, state: TaskRunState,
    how: CancelScope, cancel: TaskCancelReason, step: Result<T, StepError<E, NodeEndReason>>,
    wait: reads::wait_task::<T, E>, state_fn: reads::state_task, input: reads::input_task::<In>,
    published: reads::published_task, wait_published: reads::wait_published_task,
    wait_published_after: reads::wait_published_task_after,
    cancel_fn: commands::cancel_task, step_outcome: reads::task_step_outcome::<T, E>
);

run_ops_impl!(
    DurableRunRef<In, T, E>,
    bounds: [In: serde::de::DeserializeOwned, T: serde::de::DeserializeOwned, E: StoredError],
    name: workflow_name,
    version: |this: &Self| Some(this.workflow_version()),
    in: In, out: T, fail: E, end: DurableRunEndReason, code: WorkflowRunStateCode, state: WorkflowRunState,
    how: RunningSteps, cancel: WorkflowCommandReason, step: Result<T, StepError<E, ChildStepEndReason>>,
    wait: reads::wait_workflow::<T, E, DurableRunEndReason>, state_fn: reads::state_workflow, input: reads::input_workflow::<In>,
    published: reads::published_workflow, wait_published: reads::wait_published_workflow,
    wait_published_after: reads::wait_published_workflow_after,
    cancel_fn: commands::cancel_workflow, step_outcome: reads::durable_step_outcome::<T, E>
);

run_ops_impl!(
    GraphRunRef<In, T>,
    bounds: [In: serde::de::DeserializeOwned, T: serde::de::DeserializeOwned],
    name: workflow_name,
    version: |this: &Self| Some(this.workflow_version()),
    in: In, out: T, fail: NoError, end: GraphRunEndReason, code: WorkflowRunStateCode, state: WorkflowRunState,
    how: RunningSteps, cancel: WorkflowCommandReason, step: Result<T, StepError<NoError, GraphChildStepEndReason>>,
    wait: reads::wait_workflow::<T, NoError, GraphRunEndReason>, state_fn: reads::state_workflow, input: reads::input_workflow::<In>,
    published: reads::published_workflow, wait_published: reads::wait_published_workflow,
    wait_published_after: reads::wait_published_workflow_after,
    cancel_fn: commands::cancel_workflow, step_outcome: reads::graph_step_outcome::<T>
);
