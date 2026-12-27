//! What the client does with a run ref of each kind. The traits are supertraits of the public sealed traits
//! [`RunRef`](crate::RunRef) and [`Repeatable`](crate::Repeatable): they live in a private module, so no program names
//! them, and a generic call of the client (`wait<R: RunRef>`) reaches the code of its kind through them.

use std::convert::Infallible;
use std::time::Duration;

use perennial_core::definitions::WorkflowForm;
use perennial_core::operations::reads::ExpectedForm;
use perennial_core::operations::reads::public_state::PublicWorkflowStep;
use perennial_core::operations::wire::context::request_members::RefFormWire;
use perennial_core::operations::wire::families::reads::StepDefinition;

use crate::calls::BoxedCall;
use crate::client_shared::ClientShared;
use crate::code_sets::*;
use crate::definitions::{
    DefinitionRef, MatchKey, NoError, PerennialError, PublishedValue, Signal, Value,
};
use crate::json_values::value_of_json;
use crate::link::CallRunner;
use crate::outcomes::{
    CommandApplied, CommandOutcome, KeyedSignalOutcome, MaybeKeyedSignaled, MaybeSignaled,
    PublishedReadAnswer, PublishedWaitAnswer, SignalOutcome, Signaled, StepError, WaitAnswer,
    WaitError,
};
use crate::reasons::*;
use crate::refusal_map::FromAnyRefusal;
use crate::runs::*;
use crate::{commands, reads, wire};

/// A stored error, read from its code and its data text. A declared error type reads its data (the code is inside the
/// stored form of the enum); [`EncodedError`] keeps both as they are.
pub trait StoredError: Sized {
    fn read_stored(code: &str, data: &str) -> Result<Self, StoredErrorUnread>;
}

/// Why a stored error does not read as an error type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoredErrorUnread {
    /// The type does not declare the stored code.
    CodeNotDeclared,
    /// The stored data does not read as the type; the text says why.
    DataUnreadable(String),
}

impl<E: PerennialError> StoredError for E {
    fn read_stored(code: &str, data: &str) -> Result<E, StoredErrorUnread> {
        if !E::CODES.contains(&code) {
            return Err(StoredErrorUnread::CodeNotDeclared);
        }
        value_of_json(data.as_bytes()).map_err(StoredErrorUnread::DataUnreadable)
    }
}

impl StoredError for EncodedError {
    fn read_stored(code: &str, data: &str) -> Result<EncodedError, StoredErrorUnread> {
        let decoded = crate::runs::encoded_error_data_of_raw(data)
            .map_err(StoredErrorUnread::DataUnreadable)?;
        Ok(EncodedError {
            code: code.to_owned(),
            data: decoded,
        })
    }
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

/// Why the outcome of a step does not read as an outcome of the definition that the read named.
#[derive(Debug, Clone)]
pub enum StepReadFailure {
    /// The stored step value was erased by its codec.
    Erased,
    /// The stored value, the data of the declared error, or the cause envelope of the step end does not read.
    Unreadable(String),
    /// The step failed with this declared error code, which the error type of the definition does not name.
    UnknownErrorCode(String),
    /// A run of the definition cannot end like this: the step ran another definition, or none.
    OfAnotherDefinition(String),
}

/// What a workflow run ref names for its run: the workflow (an empty name for a ref made by `of_id`) and the form. The
/// core refuses a read or a wait of a run of another workflow or of the other form (`RunOfAnotherDefinition`).
#[derive(Debug, Clone, Copy)]
pub struct NamedWorkflow<'a> {
    pub(crate) name: &'a str,
    pub(crate) form: ExpectedForm,
}

/// What a workflow run ref names. A supertrait of the public sealed trait [`WorkflowRef`](crate::WorkflowRef).
pub trait WorkflowOps {
    fn named_workflow(&self) -> NamedWorkflow<'_>;
}

impl<In, T, E> WorkflowOps for DurableRunRef<In, T, E> {
    fn named_workflow(&self) -> NamedWorkflow<'_> {
        NamedWorkflow {
            name: self.workflow_name_str(),
            form: ExpectedForm::DurableFunction,
        }
    }
}

impl<In, T> WorkflowOps for GraphRunRef<In, T> {
    fn named_workflow(&self) -> NamedWorkflow<'_> {
        NamedWorkflow {
            name: self.workflow_name_str(),
            form: ExpectedForm::Graph,
        }
    }
}

/// What a run ref names as the source of a rerun. A supertrait of the public sealed trait [`RunRef`](crate::RunRef). The
/// trait is private to the crate, so a generic function of a program cannot call its methods, which give types of the
/// core.
pub(crate) trait RerunSource {
    /// The source task name of a task rerun, when the ref names it.
    fn rerun_task_name(&self) -> Option<&str> {
        None
    }
    /// The source definition of a workflow rerun, when the ref names it.
    fn rerun_workflow_target(&self) -> Option<(&str, u16, WorkflowForm)> {
        None
    }
    /// The workflow form of a workflow rerun from the ref's type (`Graph` or `DurableFunction`).
    fn rerun_workflow_form(&self) -> Option<WorkflowForm> {
        None
    }
}

/// The kind of the run that the type of a ref names, with the form of a workflow run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RefRunKind {
    Task,
    Workflow(RefFormWire),
}

/// The code of a run ref that depends on its kind (a task run, a durable-function run, a graph run). The `Ops…`
/// types equal the types of [`RunRef`](crate::RunRef) (the bounds of `RunRef` say so), so a generic call of the client
/// answers the types of the ref.
pub trait RunOps: Sized {
    type OpsIn;
    type OpsOut;
    type OpsFail;
    type OpsEnd;
    type OpsCode: Copy;
    type OpsFacts;
    type OpsHow: Send;
    type OpsCancel: FromAnyRefusal;
    /// The reasons of `ChangeOf::end` of this kind of run.
    type OpsChangeEnd: FromAnyRefusal;
    type OpsStep;

    /// What the type of the ref says of the run.
    const RUN_FORM: RefRunKind;

    /// The name of the definition that the ref names; empty for a ref made by `of_id`.
    fn definition_name(&self) -> &str;
    /// The id of the run.
    fn to_run_id(&self) -> RunId;
    /// A ref of the same definition for the run `id`.
    fn with_run(&self, id: &RunId) -> Self;

    fn wait<'a>(
        shared: &'a ClientShared,
        run: &'a Self,
        max_wait: Duration,
    ) -> BoxedCall<
        'a,
        Result<WaitAnswer<Self::OpsOut, Self::OpsCode>, WaitError<Self::OpsFail, Self::OpsEnd>>,
    >;
    fn state<'a>(
        shared: &'a CallRunner,
        run: &'a Self,
    ) -> BoxedCall<'a, Result<Self::OpsFacts, ReadReason>>;
    fn input<'a>(
        shared: &'a ClientShared,
        run: &'a Self,
    ) -> BoxedCall<'a, Result<Self::OpsIn, InputReadReason>>;
    fn published<'a, V: Value>(
        shared: &'a CallRunner,
        run: &'a Self,
        value: PublishedValue<V>,
    ) -> BoxedCall<'a, Result<PublishedReadAnswer<V>, PublishedReadReason>>;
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
    ) -> BoxedCall<'a, Result<PublishedWaitAnswer<V, Self::OpsCode>, TokenPublishedWaitReason>>;
    /// A cancel of the run. `N` is the reason set of the caller: the client's, a no-wait app's or a recorded call's.
    fn cancel<'a, N: FromAnyRefusal + 'a>(
        shared: &'a CallRunner,
        run: &'a Self,
        how: Self::OpsHow,
        reason: &'a str,
    ) -> BoxedCall<'a, CommandOutcome<N>>;
    /// The answer of `ChangeOf::end` for this kind of run, read from the answer of the core.
    fn change_end_decode(
        kind: &crate::context::ChangeKind,
        answer: perennial_core::host::ChangeAnswer,
        codec: &dyn perennial_core::values::ValueCodec,
    ) -> Result<Result<Self::OpsOut, StepError<Self::OpsFail, Self::OpsEnd>>, Self::OpsChangeEnd>;
    /// A recorded cancel of the run from a durable body. `N` is the reason set of the recorded call.
    fn recorded_cancel<'a, N: FromAnyRefusal + 'a>(
        inner: &'a crate::durable_calls::DurableInner,
        run: &'a Self,
        how: Self::OpsHow,
        reason: &'a str,
    ) -> BoxedCall<'a, Result<CommandApplied, N>>;
    /// The state of this kind of run from a recorded read. `Err`: the answer of the core is no state of this kind.
    fn recorded_state_of(
        read: perennial_core::host::RecordedRead,
    ) -> Result<Self::OpsFacts, perennial_core::host::RecordedRead>;
    /// The outcome that a step of this kind of run has in a step read. `None`: the step has no outcome yet.
    fn step_outcome(step: &PublicWorkflowStep) -> Result<Option<Self::OpsStep>, StepReadFailure>;
}

/// What a step read does with the definition that it names. A supertrait of the public sealed trait
/// [`StepReadDefinition`](crate::StepReadDefinition). `O`: how a step of the definition ends.
pub trait StepReadOps<O> {
    /// The definition, as the core compares it with the step.
    ///
    /// Errors: `NameInvalid` for a name that is empty or above its bound.
    fn named_definition(&self) -> Result<StepDefinition, InvalidCall>;
    /// How `step` ended, read as a step of this definition. `None`: it has not ended.
    fn outcome_of(step: &PublicWorkflowStep) -> Result<Option<O>, StepReadFailure>;
}

impl<R: RunRef> StepReadOps<R::StepOutcome> for DefinitionRef<R> {
    fn named_definition(&self) -> Result<StepDefinition, InvalidCall> {
        let name = wire::registered_name(CallName::Step, "definition", self.name())?;
        Ok(match self.version() {
            // Only a workflow has a version.
            Some(_) => StepDefinition::Workflow(name),
            None => StepDefinition::Task(name),
        })
    }

    fn outcome_of(step: &PublicWorkflowStep) -> Result<Option<R::StepOutcome>, StepReadFailure> {
        R::step_outcome(step)
    }
}

impl<P: Value, M: MatchKey> StepReadOps<Result<P, StepError<NoError, SignalWaitEndReason>>>
    for Signal<P, Infallible, M>
{
    fn named_definition(&self) -> Result<StepDefinition, InvalidCall> {
        wire::registered_name(CallName::Step, "definition", self.name()).map(StepDefinition::Signal)
    }

    fn outcome_of(
        step: &PublicWorkflowStep,
    ) -> Result<Option<Result<P, StepError<NoError, SignalWaitEndReason>>>, StepReadFailure> {
        reads::signal_wait_outcome(step)
    }
}

/// What a signal answered, before its dedup key gives it an outcome type.
#[derive(Debug)]
pub enum SignalFacts<R, N> {
    /// The signal committed.
    Signaled(Signaled<R>),
    /// Nothing was written.
    NotSignaled(N),
    /// The reply was lost; the signal went to the run `run_id`.
    Lost {
        run_id: WorkflowRunId,
        reply: LostReply<RepairByRepeat>,
    },
}

impl<R, N> SignalFacts<R, N> {
    /// The outcome of a signal with no dedup key.
    pub(crate) fn unkeyed(self) -> SignalOutcome<R, N> {
        match self {
            SignalFacts::Signaled(sent) => SignalOutcome::Signaled(sent),
            SignalFacts::NotSignaled(reason) => SignalOutcome::NotSignaled(reason),
            SignalFacts::Lost { run_id, reply } => SignalOutcome::MaybeSignaled(MaybeSignaled {
                run_id,
                reason: reply.retyped_checked("signal"),
                reply: std::marker::PhantomData,
            }),
        }
    }

    /// The outcome of a signal with a dedup key.
    pub(crate) fn keyed(self) -> KeyedSignalOutcome<R, N> {
        match self {
            SignalFacts::Signaled(sent) => KeyedSignalOutcome::Signaled(sent),
            SignalFacts::NotSignaled(reason) => KeyedSignalOutcome::NotSignaled(reason),
            SignalFacts::Lost { run_id, reply } => {
                KeyedSignalOutcome::MaybeKeyedSignaled(MaybeKeyedSignaled {
                    run_id,
                    reason: reply.into_same_call(),
                    reply: std::marker::PhantomData,
                })
            }
        }
    }
}

/// `Client::repeat` of a lost call: `O` is the outcome of the repeat.
pub trait RepeatOps<O>: Sized {
    fn repeat_with<'a>(self, runner: &'a CallRunner) -> BoxedCall<'a, O>
    where
        Self: 'a;
}

/// `RunOps` for one kind of ref. `task`/`workflow`: the functions of `reads` and `commands` of the kind. `named`: the
/// method that gives what the ref names, as the reads of the kind take it.
macro_rules! run_ops_impl {
    (
        $ref:ident < $($param:ident),* >,
        bounds: [$($bound:tt)*],
        name: $name:ident,
        form: $form:expr,
        in: $in:ty, out: $out:ty, fail: $fail:ty, end: $end:ty, code: $code:ty, state: $state:ty,
        how: $how:ty, cancel: $cancel:ty, change_end: $change_end:ty, step: $step:ty,
        named: $named:ident,
        wait: $wait:expr, state_fn: $state_fn:expr, input: $input:expr,
        published: $published:expr, wait_published: $wait_published:expr, wait_published_after: $wait_after:expr,
        cancel_fn: $cancel_fn:expr, step_outcome: $step_outcome:expr,
        recorded_cancel_fn: $recorded_cancel_fn:expr, recorded_state: $recorded_state:expr,
        change_end_fn: $change_end_fn:expr
    ) => {
        impl<$($param),*> RunOps for $ref<$($param),*> where $($bound)* {
            type OpsIn = $in;
            type OpsOut = $out;
            type OpsFail = $fail;
            type OpsEnd = $end;
            type OpsCode = $code;
            type OpsFacts = $state;
            type OpsHow = $how;
            type OpsCancel = $cancel;
            type OpsChangeEnd = $change_end;
            type OpsStep = $step;

            const RUN_FORM: RefRunKind = $form;

            fn definition_name(&self) -> &str {
                self.$name()
            }
            fn to_run_id(&self) -> RunId {
                self.run_id()
            }
            fn with_run(&self, id: &RunId) -> Self {
                self.with_run_id(id)
            }
            fn wait<'a>(shared: &'a ClientShared, run: &'a Self, max_wait: Duration)
                -> BoxedCall<'a, Result<WaitAnswer<$out, $code>, WaitError<$fail, $end>>> {
                Box::pin($wait(shared, run.id(), run.$named(), max_wait))
            }
            fn state<'a>(shared: &'a CallRunner, run: &'a Self) -> BoxedCall<'a, Result<$state, ReadReason>> {
                Box::pin($state_fn(shared, run.id(), run.$named()))
            }
            fn input<'a>(shared: &'a ClientShared, run: &'a Self) -> BoxedCall<'a, Result<$in, InputReadReason>> {
                Box::pin($input(shared, run.id(), run.$named()))
            }
            fn published<'a, V: Value>(shared: &'a CallRunner, run: &'a Self, value: PublishedValue<V>)
                -> BoxedCall<'a, Result<PublishedReadAnswer<V>, PublishedReadReason>> {
                Box::pin($published(shared, run.id(), run.$named(), value))
            }
            fn wait_published<'a, V: Value>(shared: &'a ClientShared, run: &'a Self, value: PublishedValue<V>, max_wait: Duration)
                -> BoxedCall<'a, Result<PublishedWaitAnswer<V, $code>, PublishedWaitReason>> {
                Box::pin($wait_published(shared, run.id(), run.$named(), value, max_wait))
            }
            fn wait_published_after<'a, V: Value>(shared: &'a ClientShared, run: &'a Self, value: PublishedValue<V>, after: &'a ChangeToken, max_wait: Duration)
                -> BoxedCall<'a, Result<PublishedWaitAnswer<V, $code>, TokenPublishedWaitReason>> {
                Box::pin($wait_after(shared, run.id(), run.$named(), value, after, max_wait))
            }
            fn cancel<'a, N: FromAnyRefusal + 'a>(shared: &'a CallRunner, run: &'a Self, how: $how, reason: &'a str)
                -> BoxedCall<'a, CommandOutcome<N>> {
                Box::pin($cancel_fn(shared, run.id(), run.$named(), how, reason))
            }
            fn change_end_decode(
                kind: &crate::context::ChangeKind,
                answer: perennial_core::host::ChangeAnswer,
                codec: &dyn perennial_core::values::ValueCodec,
            ) -> Result<Result<$out, StepError<$fail, $end>>, $change_end> {
                $change_end_fn(kind, answer, codec)
            }
            fn recorded_cancel<'a, N: FromAnyRefusal + 'a>(
                inner: &'a crate::durable_calls::DurableInner,
                run: &'a Self,
                how: $how,
                reason: &'a str,
            ) -> BoxedCall<'a, Result<CommandApplied, N>> {
                Box::pin(async move { $recorded_cancel_fn(inner, &crate::recorded_calls::OtherRun::of(run), how, reason).await })
            }
            fn recorded_state_of(read: perennial_core::host::RecordedRead)
                -> Result<$state, perennial_core::host::RecordedRead> {
                $recorded_state(read)
            }
            fn step_outcome(step: &PublicWorkflowStep)
                -> Result<Option<$step>, StepReadFailure> {
                $step_outcome(step)
            }
        }
    };
}

run_ops_impl!(
    TaskRunRef<In, T, E>,
    bounds: [In: serde::de::DeserializeOwned, T: serde::de::DeserializeOwned, E: StoredError],
    name: task_name_str,
    form: RefRunKind::Task,
    in: In, out: T, fail: E, end: TaskRunEndReason, code: TaskRunStateCode, state: TaskRunFacts,
    how: CancelScope, cancel: TaskCancelReason, change_end: ChangeOfTaskEndReason, step: Result<T, StepError<E, NodeEndReason>>,
    named: task_name_str,
    wait: reads::wait_task::<T, E>, state_fn: reads::state_task, input: reads::input_task::<In>,
    published: reads::published_task, wait_published: reads::wait_published_task,
    wait_published_after: reads::wait_published_task_after,
    cancel_fn: commands::cancel_task, step_outcome: reads::task_step_outcome::<T, E>,
    recorded_cancel_fn: crate::recorded_calls::cancel_task, recorded_state: crate::recorded_calls::task_state_of,
    change_end_fn: crate::change_waits::decode_end::<T, E, TaskRunEndReason, ChangeOfTaskEndReason>
);

run_ops_impl!(
    DurableRunRef<In, T, E>,
    bounds: [In: serde::de::DeserializeOwned, T: serde::de::DeserializeOwned, E: StoredError],
    name: workflow_name_str,
    form: RefRunKind::Workflow(RefFormWire::DurableFunction),
    in: In, out: T, fail: E, end: DurableRunEndReason, code: WorkflowRunStateCode, state: WorkflowRunFacts,
    how: RunningSteps, cancel: WorkflowCommandReason, change_end: ChangeOfWorkflowEndReason, step: Result<T, StepError<E, ChildStepEndReason>>,
    named: named_workflow,
    wait: reads::wait_workflow::<T, E, DurableRunEndReason>, state_fn: reads::state_workflow, input: reads::input_workflow::<In>,
    published: reads::published_workflow, wait_published: reads::wait_published_workflow,
    wait_published_after: reads::wait_published_workflow_after,
    cancel_fn: commands::cancel_workflow, step_outcome: reads::durable_step_outcome::<T, E>,
    recorded_cancel_fn: crate::recorded_calls::cancel_workflow, recorded_state: crate::recorded_calls::workflow_state_of,
    change_end_fn: crate::change_waits::decode_end::<T, E, DurableRunEndReason, ChangeOfWorkflowEndReason>
);

run_ops_impl!(
    GraphRunRef<In, T>,
    bounds: [In: serde::de::DeserializeOwned, T: serde::de::DeserializeOwned],
    name: workflow_name_str,
    form: RefRunKind::Workflow(RefFormWire::Graph),
    in: In, out: T, fail: NoError, end: GraphRunEndReason, code: WorkflowRunStateCode, state: WorkflowRunFacts,
    how: RunningSteps, cancel: WorkflowCommandReason, change_end: ChangeOfWorkflowEndReason, step: Result<T, StepError<NoError, GraphChildStepEndReason>>,
    named: named_workflow,
    wait: reads::wait_workflow::<T, NoError, GraphRunEndReason>, state_fn: reads::state_workflow, input: reads::input_workflow::<In>,
    published: reads::published_workflow, wait_published: reads::wait_published_workflow,
    wait_published_after: reads::wait_published_workflow_after,
    cancel_fn: commands::cancel_workflow, step_outcome: reads::graph_step_outcome::<T>,
    recorded_cancel_fn: crate::recorded_calls::cancel_workflow, recorded_state: crate::recorded_calls::workflow_state_of,
    change_end_fn: crate::change_waits::decode_end::<T, NoError, GraphRunEndReason, ChangeOfWorkflowEndReason>
);

#[cfg(test)]
mod tests {
    use super::*;
    use perennial_core::operations::reads::public_state::PublicStepOutcome;
    use perennial_core::operations::reads::{DecodedValue, WorkflowStepKind, WorkflowStepState};

    fn succeeded_step(value: &str) -> PublicWorkflowStep {
        PublicWorkflowStep {
            workflow_run_id: uuid::Uuid::from_u128(1),
            step_seq: 1,
            node_id: None,
            kind: WorkflowStepKind::QueuedTask,
            state: WorkflowStepState::Succeeded,
            task_run_id: Some(uuid::Uuid::from_u128(2)),
            child_workflow_run_id: None,
            target_workflow_run_id: None,
            due_at: None,
            started_at: None,
            ended_at: Some(chrono::Utc::now()),
            recorded_at: chrono::Utc::now(),
            end: Some(perennial_core::catalog::RunEndKind::Completed),
            ended_rank: None,
            remaining_dependencies: None,
            succeeded_dependencies: None,
            failed_dependencies: None,
            outcome: Some(PublicStepOutcome::Succeeded {
                value: DecodedValue::Decoded(value.as_bytes().to_vec()),
            }),
        }
    }

    /// A step that ended with a returned failed outcome: the core writes its code and the cause envelope as data.
    fn returned_failed_outcome_step() -> PublicWorkflowStep {
        let envelope = r#"{"v":1,"kind":"FAILED_OUTCOME","outcome":"FailedOutcome","code":"UNHANDLED_EXCEPTION","message":null,"data_text":null,"ended_at_micros":null,"cause":null}"#;
        PublicWorkflowStep {
            state: WorkflowStepState::Failed,
            end: Some(perennial_core::catalog::RunEndKind::Failed),
            outcome: Some(PublicStepOutcome::Failed {
                code: "FAILED_OUTCOME_RETURNED".to_owned(),
                message: Some("the code returned a failed outcome".to_owned()),
                data: Some(DecodedValue::Decoded(envelope.as_bytes().to_vec())),
            }),
            ..succeeded_step("null")
        }
    }

    /// A typed read through a ref of type `R`: the readers come from the type, not from the value.
    fn read_through<R: RunRef>(
        _ref_of_any_origin: &R,
        step: &PublicWorkflowStep,
    ) -> Option<<R as RunRef>::StepOutcome> {
        R::step_outcome(step).unwrap_or_default()
    }

    /// A typed read through the ref type `R` alone: the readers come from the type.
    fn read_by_type<R: RunRef>(step: &PublicWorkflowStep) -> Option<<R as RunRef>::StepOutcome> {
        R::step_outcome(step).expect("the step reads")
    }

    #[test]
    fn a_ref_rebuilt_from_its_wire_form_reads_typed_like_any_other_ref() {
        let made: TaskRunRef<String, String, NoError> = TaskRunRef::of_parts(
            TaskRunId::of_core(perennial_core::refusal::TaskRunId::new(
                uuid::Uuid::from_u128(7),
            )),
            "echo".to_owned(),
        );
        let wire = serde_json::to_string(&made).expect("a ref serializes");
        let rebuilt: TaskRunRef<String, String, NoError> =
            serde_json::from_str(&wire).expect("a ref reads back");
        let step = succeeded_step("\"done\"");
        match read_through(&rebuilt, &step) {
            Some(Ok(value)) => assert_eq!(value, "done"),
            Some(Err(StepError::Failed(never))) => match never {},
            Some(Err(StepError::NotCompleted(other))) => {
                panic!("a completed step is not an end reason: {other:?}")
            }
            None => panic!("the step has an outcome"),
        }
        assert_eq!(rebuilt.id(), made.id());
        assert_eq!(rebuilt.task_name(), RefFact::Known("echo"));
    }

    #[test]
    fn a_ref_of_an_id_alone_keeps_the_stored_value_encoded() {
        let by_id = TaskRunRef::of_id(TaskRunId::of_core(perennial_core::refusal::TaskRunId::new(
            uuid::Uuid::from_u128(9),
        )));
        let step = succeeded_step("{\"a\": 1}");
        match read_through(&by_id, &step) {
            Some(Ok(value)) => assert_eq!(value.text, "{\"a\": 1}"),
            other => panic!("the value stays encoded: {other:?}"),
        }
    }

    #[test]
    fn a_durable_function_step_that_returned_a_failed_outcome_reads_as_failed_outcome_returned() {
        let step = returned_failed_outcome_step();
        let read = read_by_type::<DurableRunRef<String, String, NoError>>(&step)
            .expect("the step has an outcome");
        match read {
            Err(StepError::NotCompleted(not_completed)) => {
                assert_eq!(
                    not_completed.reason.code(),
                    ReasonCode::FailedOutcomeReturned
                );
            }
            other => panic!("a returned failed outcome is a NotCompleted end: {other:?}"),
        }
    }

    #[test]
    fn a_graph_step_that_returned_a_failed_outcome_reads_as_failed_outcome_returned() {
        let step = returned_failed_outcome_step();
        let read =
            read_by_type::<GraphRunRef<String, String>>(&step).expect("the step has an outcome");
        match read {
            Err(StepError::NotCompleted(not_completed)) => {
                assert_eq!(
                    not_completed.reason.code(),
                    ReasonCode::FailedOutcomeReturned
                );
            }
            other => panic!("a returned failed outcome is a NotCompleted end: {other:?}"),
        }
    }
}
