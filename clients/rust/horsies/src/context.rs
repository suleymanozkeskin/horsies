//! What code sees inside a worker: an attempt and its no-wait app, a workflow context, a graph builder, end hook
//! inputs. The blocking forms are in [`crate::blocking`].

use std::convert::Infallible;
use std::marker::PhantomData;
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::app::{
    InfrastructureRefusal, KeyedSendError, NoWaitCommandError, ReadRefusal, RecordedCommandError,
    RepeatError, RequestEndRefusal, RunRef, SendError, SignalError, SignalOrStartError,
    UnblockRefusal, ValueReadError, VersionMoveRefusal,
};
use crate::definitions::{
    DatabaseStepCall, DurableFunction, EndHook, HorsiesError, InlineStepCall, Once, Patch,
    PublishedValue, SignalCall, TaskCall, TimeBound, Value, WorkflowCall,
};
use crate::results::{
    refusal_enum, AttemptLostClaim, CommandNotAllowedInState, DeployError, InlineStepHasNoOutput,
    InvalidCall, KeyConflict, KeyRunEndedInsideWindow, KeyRunEndedKeyKeptForever, KeyRunEnding,
    NewSegmentWithOpenSteps, OutcomeUnknown, OutcomeUnknownCallAgain, OutputAfterLimit,
    RunAlreadyEnded, RunDroppedByRetention, RunLimitFull, RunNotFound, RunNotFoundMayStillCommit,
    RunOfAnotherDefinition, SignalAlreadyReplied, SignalBufferFull, SignalDedupKeyConflict,
    SignalRefusedWorkflowRunEnding, TokenOfAnotherRun, TransientError, ValueErased,
    WaitTargetRunsInsideWakeUp,
};
use crate::runs::{
    Cancelled, ChangeToken, CommandApplied, DeadlinePassed, EndJoinNotMet, EndRequestRecorded,
    NodeSkipped, Origin, QuarantineId, Repaired, ReplyNotComing, RunEndKind, RunEndedValueTooLarge,
    RunningSteps, Seen, Sent, SignalSent, Started, StepEndKind, StopRequested, SystemFailure,
    TaskRunId, TaskRunRef, VersionMoveRecorded, WorkerId, WorkflowRunId, WorkflowRunRef,
    WorkflowRunState,
};

pub(crate) mod sealed {
    use horsies_core::host::{DurableHandle, WaitAllMemberAnswer, WaitFirstAnswer};
    use horsies_core::operations::wire::context::request_members::WaitMemberWire;
    use horsies_core::values::ValueCodec as CoreValueCodec;

    use crate::results::{CallName, InvalidCall};

    pub trait Sealed {}

    pub trait NodeOps {
        fn node_ref(&self) -> (u64, i32);
    }

    pub trait AnyWaitMemberOps {
        type MemberAnswer;

        fn to_wait_member_wire(
            &self,
            call: CallName,
            specs: &crate::registry::CallSpecs,
        ) -> Result<WaitMemberWire, InvalidCall>;

        fn decode_first(
            &self,
            answer: WaitFirstAnswer,
            codec: &dyn CoreValueCodec,
        ) -> Self::MemberAnswer;

        fn decode_all_item(
            &self,
            answer: WaitAllMemberAnswer,
            codec: &dyn CoreValueCodec,
        ) -> Self::MemberAnswer;
    }

    pub trait WaitFirstMembersOps {
        type FirstAnswer;
        type AllTupleAnswers;

        fn to_wait_wires(
            &self,
            call: CallName,
            specs: &crate::registry::CallSpecs,
        ) -> Result<Vec<WaitMemberWire>, InvalidCall>;

        fn decode_wait_first(
            &self,
            answer: WaitFirstAnswer,
            codec: &dyn CoreValueCodec,
        ) -> Self::FirstAnswer;

        fn decode_wait_all_tuple(
            &self,
            answers: Vec<WaitAllMemberAnswer>,
            codec: &dyn CoreValueCodec,
        ) -> Self::AllTupleAnswers;
    }

    pub trait WaitAllMembersOps {
        type TupleAnswers;

        fn handles(&self) -> Vec<DurableHandle>;

        fn to_pending_wires(&self) -> Vec<WaitMemberWire>;

        fn decode_pending_tuple(&self, answers: Vec<WaitAllMemberAnswer>) -> Self::TupleAnswers;
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Task attempts
// ---------------------------------------------------------------------------------------------------------------------

/// The refusals of a write of live output.
#[derive(Debug, Clone)]
pub enum OutputWriteError {
    AttemptLostClaim(AttemptLostClaim),
    OutputAfterLimit(OutputAfterLimit),
    InlineStepHasNoOutput(InlineStepHasNoOutput),
    InvalidCall(InvalidCall),
    DeployError(DeployError),
    TransientError(TransientError),
    OutcomeUnknownCallAgain(OutcomeUnknownCallAgain),
}

refusal_enum!(OutputWriteError {
    AttemptLostClaim,
    OutputAfterLimit,
    InlineStepHasNoOutput,
    InvalidCall,
    DeployError,
    TransientError,
    OutcomeUnknownCallAgain
});

/// The refusals of a publish from a task attempt.
#[derive(Debug, Clone)]
pub enum AttemptPublishError {
    AttemptLostClaim(AttemptLostClaim),
    InvalidCall(InvalidCall),
    DeployError(DeployError),
    TransientError(TransientError),
    OutcomeUnknownCallAgain(OutcomeUnknownCallAgain),
}

refusal_enum!(AttemptPublishError {
    AttemptLostClaim,
    InvalidCall,
    DeployError,
    TransientError,
    OutcomeUnknownCallAgain
});

/// The live output of one attempt: an ordered history of byte chunks (at most 65,536 bytes per chunk; no per-attempt
/// chunk or 16 MiB cap). Chunk numbers are 1-based and strictly increasing across attempts of the task run.
#[derive(Debug)]
pub struct OutputWriter {
    handle: crate::link::HeldAttempt,
    attempt_run: Option<horsies_core::operations::attempts::AttemptRun>,
    next_seq: std::sync::Arc<std::sync::atomic::AtomicI32>,
}

impl OutputWriter {
    pub async fn write(&self, chunk: &[u8]) -> Result<(), OutputWriteError> {
        use horsies_core::operations::attempts::{OutputChunk, OutputSeq, WriteOutput};
        use std::sync::atomic::Ordering;

        let Some(run) = self.attempt_run else {
            return Err(OutputWriteError::InlineStepHasNoOutput(
                InlineStepHasNoOutput {
                    subject: crate::results::RefusalSubject {
                        call: crate::results::CallName::WriteOutput,
                        target: None,
                    },
                    detail: "an inline step has no live output stream".to_owned(),
                },
            ));
        };
        let chunk = OutputChunk::new(chunk.to_vec()).map_err(|err| {
            OutputWriteError::InvalidCall(crate::wire::invalid_call(
                crate::results::CallName::WriteOutput,
                crate::results::InvalidCallCode::ByteSizeOutOfRange,
                "chunk",
                err.to_string(),
            ))
        })?;
        let seq_num = self.next_seq.load(Ordering::Acquire);
        let seq = OutputSeq::new(seq_num).map_err(|err| {
            OutputWriteError::InvalidCall(crate::wire::invalid_call(
                crate::results::CallName::WriteOutput,
                crate::results::InvalidCallCode::CountOutOfRange,
                "chunk",
                err.to_string(),
            ))
        })?;
        match self.handle.run_own(WriteOutput { run, seq, chunk }).await {
            Ok(()) => {
                self.next_seq
                    .store(seq_num.saturating_add(1), Ordering::Release);
                Ok(())
            }
            Err(refusal) => Err(crate::refusal_map::refusal_of(refusal)),
        }
    }
}

/// The calls of a task body that start, read or command other work. It has no wait: a body must not hold its seat
/// while another run needs one. `state` and `published` are one-shot reads (do not poll them in a tight loop). A lost
/// reply is repaired with `repeat`.
pub struct NoWaitApp {
    runner: crate::link::CallRunner,
    specs: std::sync::Arc<crate::registry::CallSpecs>,
}

impl std::fmt::Debug for NoWaitApp {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("NoWaitApp")
    }
}

impl NoWaitApp {
    pub async fn send<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: TaskCall<In, T, E>,
    ) -> Result<Sent<TaskRunRef<In, T, E>>, SendError<Sent<TaskRunRef<In, T, E>>>> {
        crate::calls::send_task_on(&self.runner, &self.specs, call, None).await
    }
    pub async fn send_keyed<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: TaskCall<In, T, E>,
        key: Once,
    ) -> Result<Sent<TaskRunRef<In, T, E>>, KeyedSendError<Sent<TaskRunRef<In, T, E>>>> {
        crate::calls::send_task_on(&self.runner, &self.specs, call, Some(key)).await
    }
    pub async fn start<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: WorkflowCall<In, T, E>,
    ) -> Result<Started<WorkflowRunRef<In, T, E>>, SendError<Started<WorkflowRunRef<In, T, E>>>>
    {
        crate::calls_workflow::start_workflow_on(&self.runner, &self.specs, call, None).await
    }
    pub async fn start_keyed<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: WorkflowCall<In, T, E>,
        key: Once,
    ) -> Result<Started<WorkflowRunRef<In, T, E>>, KeyedSendError<Started<WorkflowRunRef<In, T, E>>>>
    {
        crate::calls_workflow::start_workflow_on(&self.runner, &self.specs, call, Some(key)).await
    }
    pub async fn signal<In, T, E, P: Value, R: Send + 'static>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        signal: SignalCall<P, R>,
    ) -> Result<SignalSent<R>, SignalError<SignalSent<R>>> {
        crate::calls_workflow::signal_workflow_on(&self.runner, run, signal).await
    }
    /// Signals the key's open run, or starts a run with the key and the signal, in one transaction.
    pub async fn signal_or_start<
        In: Value,
        T: Value,
        E: HorsiesError,
        P: Value,
        R: Send + 'static,
    >(
        &self,
        call: WorkflowCall<In, T, E>,
        key: Once,
        signal: SignalCall<P, R>,
    ) -> Result<
        SignaledOrStarted<WorkflowRunRef<In, T, E>, SignalSent<R>>,
        SignalOrStartError<SignaledOrStarted<WorkflowRunRef<In, T, E>, SignalSent<R>>>,
    > {
        crate::calls_workflow::signal_or_start_on(&self.runner, &self.specs, call, key, signal)
            .await
    }
    pub async fn state<R: RunRef>(&self, run: &R) -> Result<R::State, ReadRefusal> {
        run.state_in_attempt(&self.runner).await
    }
    pub async fn published<R: RunRef, V: Value>(
        &self,
        run: &R,
        value: PublishedValue<V>,
    ) -> Result<Option<V>, ValueReadError> {
        run.published_in_attempt(&self.runner, value).await
    }
    pub async fn repeat<S>(&self, lost: OutcomeUnknown<S>) -> Result<Repaired<S>, RepeatError<S>> {
        crate::calls::repeat_on(&self.runner, lost).await
    }
    pub async fn cancel<R: RunRef>(
        &self,
        run: &R,
        how: R::CancelHow,
        reason: &str,
    ) -> Result<CommandApplied, NoWaitCommandError<CommandApplied, R::CancelRefusal>> {
        run.cancel_in_attempt(&self.runner, how, reason).await
    }
    pub async fn pause<In, T, E>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        reason: &str,
    ) -> Result<CommandApplied, NoWaitCommandError<CommandApplied, CommandNotAllowedInState>> {
        crate::calls_commands::pause_workflow_on(&self.runner, run, reason).await
    }
    pub async fn resume<In, T, E>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        reason: &str,
    ) -> Result<CommandApplied, NoWaitCommandError<CommandApplied, CommandNotAllowedInState>> {
        crate::calls_commands::resume_workflow_on(&self.runner, run, reason).await
    }
    pub async fn unblock<In, T, E>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        quarantine: &QuarantineId,
        reason: &str,
    ) -> Result<CommandApplied, NoWaitCommandError<CommandApplied, UnblockRefusal>> {
        crate::calls_commands::unblock_workflow_on(&self.runner, run, quarantine, reason).await
    }
    /// Ends the workflow run as `Failed` (`FailedByRun`) and cancels open steps; `running_steps` controls running steps.
    pub async fn fail<In, T, E>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        running_steps: RunningSteps,
        reason: &str,
    ) -> Result<CommandApplied, NoWaitCommandError<CommandApplied, CommandNotAllowedInState>> {
        crate::calls_commands::fail_workflow_on(&self.runner, run, running_steps, reason).await
    }
    /// Requests end of a durable function run (`window`: > 0, no maximum). Graph runs refuse with `GraphRunRefusesEndRequest`.
    pub async fn request_end<In, T, E>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        window: Duration,
        reason: &str,
    ) -> Result<EndRequestRecorded, NoWaitCommandError<EndRequestRecorded, RequestEndRefusal>> {
        crate::calls_commands::request_end_on(&self.runner, run, window, reason).await
    }
    pub async fn move_to_version<In, T, E>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        version: u16,
        reason: &str,
    ) -> Result<VersionMoveRecorded, NoWaitCommandError<VersionMoveRecorded, VersionMoveRefusal>>
    {
        crate::calls_commands::move_to_version_on(&self.runner, run, version, reason).await
    }
}

/// The resolved facts of an attempt (from the child host scope or the test runtime fence).
#[derive(Debug)]
pub(crate) struct AttemptFacts {
    run: TaskRunId,
    number: u32,
    fencing_token: u64,
    operation_key: String,
    worker: WorkerId,
    origin: Origin,
    root_origin: Origin,
    attempt_run: Option<horsies_core::operations::attempts::AttemptRun>,
}

/// One attempt of a task run, as its `async fn` body sees it.
#[derive(Debug)]
pub struct Attempt {
    handle: crate::link::HeldAttempt,
    output: OutputWriter,
    app: NoWaitApp,
    facts: AttemptFacts,
}

impl Attempt {
    fn from_parts(
        handle: crate::link::HeldAttempt,
        specs: std::sync::Arc<crate::registry::CallSpecs>,
        facts: AttemptFacts,
    ) -> Attempt {
        Attempt {
            output: OutputWriter {
                handle: handle.clone(),
                attempt_run: facts.attempt_run,
                next_seq: std::sync::Arc::new(std::sync::atomic::AtomicI32::new(1)),
            },
            app: NoWaitApp {
                runner: crate::link::CallRunner::attempt(handle.clone()),
                specs,
            },
            handle,
            facts,
        }
    }

    fn facts_from_fence(
        handle: &horsies_core::client::AttemptHandle,
        fallback_run: Option<(uuid::Uuid, u32)>,
    ) -> AttemptFacts {
        use horsies_core::client::HeldFence;
        use horsies_core::operations::attempts::{AttemptRun, RetentionClassId};
        use horsies_core::operations::CallOrigin;

        match handle.fence() {
            HeldFence::Here(CallOrigin::Attempt(queued)) => {
                let core_run = horsies_core::refusal::TaskRunId::new(queued.fence.task_run_id);
                let attempt_num =
                    crate::link::narrowed::<_, u32>("context.rs", queued.fence.attempt);
                let retention_class = RetentionClassId::new(1).ok();
                AttemptFacts {
                    run: TaskRunId::of_core(core_run),
                    number: attempt_num,
                    fencing_token: u64::from(attempt_num),
                    operation_key: queued.fence.task_run_id.to_string(),
                    worker: WorkerId::of_core(horsies_core::text_forms::WorkerIdText(
                        queued.fence.worker_id,
                    )),
                    origin: Origin::SentByCaller,
                    root_origin: Origin::SentByCaller,
                    attempt_run: retention_class.map(|retention_class| AttemptRun {
                        run: core_run,
                        retention_class,
                    }),
                }
            }
            HeldFence::Here(CallOrigin::InlineStep(inline)) => {
                let core_run = inline.step_task_run;
                AttemptFacts {
                    run: TaskRunId::of_core(core_run),
                    number: 1,
                    fencing_token: 1,
                    operation_key: core_run.uuid().to_string(),
                    worker: WorkerId::of_core(horsies_core::text_forms::WorkerIdText(0)),
                    origin: Origin::SentByRun {
                        run: crate::results::RunId::Workflow(WorkflowRunId::of_core(
                            inline.workflow_run,
                        )),
                        step: None,
                    },
                    root_origin: Origin::SentByCaller,
                    attempt_run: None,
                }
            }
            HeldFence::Here(CallOrigin::App) | HeldFence::InWorkerParent => {
                if let Some((run_id, number)) = fallback_run {
                    let core_run = horsies_core::refusal::TaskRunId::new(run_id);
                    AttemptFacts {
                        run: TaskRunId::of_core(core_run),
                        number,
                        fencing_token: u64::from(number),
                        operation_key: run_id.to_string(),
                        worker: WorkerId::of_core(horsies_core::text_forms::WorkerIdText(0)),
                        origin: Origin::SentByCaller,
                        root_origin: Origin::SentByCaller,
                        attempt_run: RetentionClassId::new(1).ok().map(|retention_class| {
                            AttemptRun {
                                run: core_run,
                                retention_class,
                            }
                        }),
                    }
                } else {
                    crate::link::defect(
                        "attempt".to_owned(),
                        "attempt facts are unavailable outside a worker child or test runtime"
                            .to_owned(),
                    )
                }
            }
        }
    }

    fn facts_from_task_attempt(attempt: &horsies_core::host::TaskAttempt) -> AttemptFacts {
        use horsies_core::host::{AttemptPlace, TestRunPlace};
        use horsies_core::operations::attempts::{AttemptRun, RetentionClassId};

        let core_run = horsies_core::refusal::TaskRunId::new(attempt.task_id());
        let (worker, attempt_run) = match attempt.place() {
            AttemptPlace::Claimed(claimed) => (
                WorkerId::of_core(horsies_core::text_forms::WorkerIdText(claimed.worker_id)),
                RetentionClassId::new(claimed.retention_class_id)
                    .ok()
                    .map(|retention_class| AttemptRun {
                        run: core_run,
                        retention_class,
                    }),
            ),
            AttemptPlace::TestRun(place) => (
                WorkerId::of_core(horsies_core::text_forms::WorkerIdText(0)),
                RetentionClassId::new(match place {
                    TestRunPlace::OfRuntimeRun { retention_class_id } => retention_class_id,
                    TestRunPlace::NoDatabase => 1,
                })
                    .ok()
                    .map(|retention_class| AttemptRun {
                        run: core_run,
                        retention_class,
                    }),
            ),
        };
        AttemptFacts {
            run: TaskRunId::of_core(core_run),
            number: attempt.attempt().get(),
            fencing_token: attempt.fencing_token().value(),
            operation_key: attempt.operation_key(),
            worker,
            origin: crate::convert::attempt_origin_of(attempt.origin()),
            root_origin: crate::convert::root_origin_of(attempt.root_origin(), attempt.origin()),
            attempt_run,
        }
    }

    /// The attempt of a stand-in body: the handle and the facts that the test runtime gives it.
    pub(crate) fn of_stand_in(
        handle: horsies_core::client::AttemptHandle,
        view: &horsies_core::testing::AttemptView,
        specs: std::sync::Arc<crate::registry::CallSpecs>,
    ) -> Attempt {
        let Ok(number) = u32::try_from(view.attempt) else {
            crate::link::defect(
                "attempt".to_owned(),
                format!("the test runtime gave the attempt number {}", view.attempt),
            )
        };
        let facts = match horsies_core::host::run_task_attempt() {
            Ok(attempt) => Self::facts_from_task_attempt(&attempt),
            Err(_) => Self::facts_from_fence(&handle, Some((view.task_run_id, number))),
        };
        Self::from_parts(crate::link::HeldAttempt(handle), specs, facts)
    }

    /// The attempt of the body that runs on this task or thread.
    pub(crate) fn of_current_scope(specs: std::sync::Arc<crate::registry::CallSpecs>) -> Attempt {
        let handle = match horsies_core::host::current_attempt() {
            Ok(handle) => handle,
            Err(missing) => crate::link::defect("attempt".to_owned(), missing.to_string()),
        };
        let facts = match horsies_core::host::run_task_attempt() {
            Ok(attempt) => Self::facts_from_task_attempt(&attempt),
            Err(_) => Self::facts_from_fence(&handle, None),
        };
        Self::from_parts(crate::link::HeldAttempt(handle), specs, facts)
    }

    pub(crate) fn split_blocking_helpers(&self) -> (OutputWriter, NoWaitApp) {
        (
            OutputWriter {
                handle: self.output.handle.clone(),
                attempt_run: self.output.attempt_run,
                next_seq: std::sync::Arc::clone(&self.output.next_seq),
            },
            NoWaitApp {
                runner: self.app.runner.clone(),
                specs: std::sync::Arc::clone(&self.app.specs),
            },
        )
    }
}

impl Attempt {
    pub fn output(&self) -> &OutputWriter {
        &self.output
    }
    /// The same text in every attempt of this task run. Give it alone as the idempotency key of an outside system that
    /// compares keys for equality.
    pub fn operation_key(&self) -> &str {
        &self.facts.operation_key
    }
    /// A number that grows with every attempt. Give it only to a store that compares tokens and refuses an older one.
    pub fn fencing_token(&self) -> u64 {
        self.facts.fencing_token
    }
    pub fn app(&self) -> &NoWaitApp {
        &self.app
    }
    pub fn run(&self) -> &TaskRunId {
        &self.facts.run
    }
    /// 1-based attempt number.
    pub fn number(&self) -> u32 {
        self.facts.number
    }
    pub fn worker(&self) -> &WorkerId {
        &self.facts.worker
    }
    /// What created this run.
    pub fn origin(&self) -> &Origin {
        &self.facts.origin
    }
    /// The top-level origin of this run's lineage (walking through steps, children, reruns, and end hooks).
    pub fn root_origin(&self) -> &Origin {
        &self.facts.root_origin
    }
    /// A stop request that reached the attempt (`None`: none).
    pub fn stop_request(&self) -> Option<StopRequested> {
        match horsies_core::host::run_stop_request() {
            horsies_core::host::RunStopRequest::Requested {
                cause,
                requested_at,
            } => Some(StopRequested {
                cause: crate::convert::stop_cause_of_cancel(cause),
                requested_at,
            }),
            horsies_core::host::RunStopRequest::NotRequested
            | horsies_core::host::RunStopRequest::NotInARun => None,
        }
    }
    /// Publishes the latest value of a declared name, fenced by the attempt's claim.
    pub async fn publish<V: Value>(
        &self,
        value: PublishedValue<V>,
        current: V,
    ) -> Result<(), AttemptPublishError> {
        use horsies_core::operations::attempts::{
            PublishFromAttempt, PublishedBytes, PublishedValueName,
        };
        let call = crate::results::CallName::Publish;
        let Some(run) = self.facts.attempt_run else {
            return Err(AttemptPublishError::InvalidCall(crate::wire::invalid_call(
                call,
                crate::results::InvalidCallCode::PublishedValueNotDeclared,
                "value",
                "an inline step cannot publish values".to_owned(),
            )));
        };
        let name = PublishedValueName::new(value.name().to_owned()).map_err(|err| {
            AttemptPublishError::InvalidCall(crate::wire::invalid_call(
                call,
                crate::results::InvalidCallCode::NameInvalid,
                "value",
                err.to_string(),
            ))
        })?;
        let bytes = serde_json::to_vec(&current).map_err(|err| {
            AttemptPublishError::InvalidCall(crate::wire::invalid_call(
                call,
                crate::results::InvalidCallCode::InputRefused,
                "current",
                err.to_string(),
            ))
        })?;
        let value = PublishedBytes::new(bytes).map_err(|err| {
            AttemptPublishError::InvalidCall(crate::wire::invalid_call(
                call,
                crate::results::InvalidCallCode::ValueTooLarge,
                "current",
                err.to_string(),
            ))
        })?;
        match self
            .handle
            .run_own(PublishFromAttempt { run, name, value })
            .await
        {
            Ok(()) => Ok(()),
            Err(refusal) => Err(crate::refusal_map::refusal_of(refusal)),
        }
    }
    /// The latest value published under this name by this task run (from an earlier attempt or earlier in this attempt).
    pub async fn read_published<V: Value>(
        &self,
        value: PublishedValue<V>,
    ) -> Result<Option<V>, ValueReadError<InfrastructureRefusal>> {
        use horsies_core::operations::attempts::{
            PublishedRead, PublishedValueName, ReadPublishedFromAttempt,
        };
        let call = crate::results::CallName::ReadPublished;
        let Some(run) = self.facts.attempt_run else {
            return Ok(None);
        };
        let name = PublishedValueName::new(value.name().to_owned()).map_err(|err| {
            ValueReadError::Refused(InfrastructureRefusal::InvalidCall(
                crate::wire::invalid_call(
                    call,
                    crate::results::InvalidCallCode::NameInvalid,
                    "value",
                    err.to_string(),
                ),
            ))
        })?;
        match self
            .handle
            .run_own(ReadPublishedFromAttempt { run, name })
            .await
        {
            Ok(PublishedRead::NotPublishedYet) => Ok(None),
            Ok(PublishedRead::Value(bytes)) => {
                match serde_json::from_slice::<V>(bytes.as_bytes()) {
                    Ok(decoded) => Ok(Some(decoded)),
                    Err(cause) => crate::link::defect(
                        "read_published".to_owned(),
                        format!("a stored published value does not read as its type: {cause}"),
                    ),
                }
            }
            Err(refusal) => Err(crate::refusal_map::refusal_of(refusal)),
        }
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Wait members
// ---------------------------------------------------------------------------------------------------------------------

/// Decoder function pointer for a `ChangeOf` wait member.
pub(crate) type ChangeDecodeFn<A> = fn(
    uuid::Uuid,
    i32,
    Option<&crate::results::TokenOfAnotherRun>,
    horsies_core::host::ChangeAnswer,
    &dyn horsies_core::values::ValueCodec,
) -> A;

/// What a [`WaitMember`] waits for.
#[derive(Debug, Clone)]
pub(crate) enum WaitMemberKind {
    Signal {
        name: &'static str,
        match_key: Option<String>,
    },
    EndRequest,
    ChangeTaskEnd {
        id: uuid::Uuid,
        task_name: String,
    },
    ChangeWorkflowEnd {
        id: uuid::Uuid,
        workflow_name: String,
        workflow_version: u16,
    },
    ChangeWorkflowState {
        id: uuid::Uuid,
        workflow_name: String,
        workflow_version: u16,
        after_seq: Option<i32>,
    },
    ChangeTaskPublished {
        id: uuid::Uuid,
        task_name: String,
        value_name: &'static str,
        after_count: Option<i32>,
    },
    ChangeWorkflowPublished {
        id: uuid::Uuid,
        workflow_name: String,
        workflow_version: u16,
        value_name: &'static str,
        after_count: Option<i32>,
    },
    ChangeReply {
        receiver_id: uuid::Uuid,
        receiver_retention: horsies_core::operations::wire::families::sends::values::RetentionWire,
        dedup_digest: uuid::Uuid,
    },
}

/// How a [`WaitMember`] decodes its core wait answer without trait bounds on `A`.
pub(crate) enum WaitMemberDecoder<A> {
    Signal(fn(horsies_core::host::ReceivedSignal) -> A),
    EndRequest(fn(horsies_core::host::EndRequested) -> A),
    Change {
        target_id: uuid::Uuid,
        seen_before: i32,
        token_error: Option<crate::results::TokenOfAnotherRun>,
        decode: ChangeDecodeFn<A>,
    },
}

impl<A> std::fmt::Debug for WaitMemberDecoder<A> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            WaitMemberDecoder::Signal(_) => f.write_str("Signal"),
            WaitMemberDecoder::EndRequest(_) => f.write_str("EndRequest"),
            WaitMemberDecoder::Change { .. } => f.write_str("Change"),
        }
    }
}

/// A member of a wait (`wait_first`, a graph signal wait). `A` is what the wait answers when this member comes first.
#[derive(Debug)]
pub struct WaitMember<A> {
    pub(crate) kind: WaitMemberKind,
    pub(crate) decoder: WaitMemberDecoder<A>,
}

impl<P: Value, R> WaitMember<SignalReceived<P, R>> {
    pub(crate) fn of_signal(
        name: &'static str,
        match_key: Option<String>,
    ) -> WaitMember<SignalReceived<P, R>> {
        WaitMember {
            kind: WaitMemberKind::Signal { name, match_key },
            decoder: WaitMemberDecoder::Signal(crate::calls_durable::decode_signal::<P, R>),
        }
    }
}

impl WaitMember<EndRequested> {
    pub(crate) fn of_end_request() -> WaitMember<EndRequested> {
        WaitMember {
            kind: WaitMemberKind::EndRequest,
            decoder: WaitMemberDecoder::EndRequest(crate::calls_durable::decode_end_request),
        }
    }
}

impl<A> WaitMember<A> {
    pub(crate) fn of_change(
        kind: WaitMemberKind,
        target_id: uuid::Uuid,
        seen_before: i32,
        token_error: Option<crate::results::TokenOfAnotherRun>,
        decode: ChangeDecodeFn<A>,
    ) -> WaitMember<A> {
        WaitMember {
            kind,
            decoder: WaitMemberDecoder::Change {
                target_id,
                seen_before,
                token_error,
                decode,
            },
        }
    }
}

/// A step or a child run that the code started and has not waited for yet (`wait_all`, `wait_first`, `stop_steps`).
#[must_use]
pub struct Pending<A> {
    handle: horsies_core::host::DurableHandle,
    decode: fn(horsies_core::host::DurableStepOutcome) -> A,
}

impl<A> std::fmt::Debug for Pending<A> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Pending")
            .field("handle", &self.handle)
            .finish()
    }
}

impl<A> Pending<A> {
    pub(crate) fn of_core(
        handle: horsies_core::host::DurableHandle,
        decode: fn(horsies_core::host::DurableStepOutcome) -> A,
    ) -> Pending<A> {
        Pending { handle, decode }
    }

    pub(crate) fn core_handle(&self) -> horsies_core::host::DurableHandle {
        self.handle
    }

    pub(crate) fn decode_outcome(&self, outcome: horsies_core::host::DurableStepOutcome) -> A {
        (self.decode)(outcome)
    }
}

impl<A> Clone for Pending<A> {
    fn clone(&self) -> Self {
        Pending {
            handle: self.handle,
            decode: self.decode,
        }
    }
}

/// A member of `wait_first`: a [`WaitMember`] or a [`Pending`].
pub trait AnyWaitMember:
    sealed::Sealed + sealed::AnyWaitMemberOps<MemberAnswer = Self::Answer>
{
    type Answer;
}

impl<A> sealed::Sealed for WaitMember<A> {}
impl<A> sealed::AnyWaitMemberOps for WaitMember<A> {
    type MemberAnswer = A;

    fn to_wait_member_wire(
        &self,
        call: crate::results::CallName,
        specs: &crate::registry::CallSpecs,
    ) -> Result<horsies_core::operations::wire::context::request_members::WaitMemberWire, InvalidCall>
    {
        crate::calls_durable::wait_member_wire_of(call, specs, &self.kind)
    }

    fn decode_first(
        &self,
        answer: horsies_core::host::WaitFirstAnswer,
        codec: &dyn horsies_core::values::ValueCodec,
    ) -> A {
        crate::calls_durable::decode_wait_first_member(&self.decoder, answer, codec)
    }

    fn decode_all_item(
        &self,
        answer: horsies_core::host::WaitAllMemberAnswer,
        codec: &dyn horsies_core::values::ValueCodec,
    ) -> A {
        crate::calls_durable::decode_wait_all_member(&self.decoder, answer, codec)
    }
}
impl<A> AnyWaitMember for WaitMember<A> {
    type Answer = A;
}
impl<A> sealed::Sealed for Pending<A> {}
impl<A> sealed::AnyWaitMemberOps for Pending<A> {
    type MemberAnswer = A;

    fn to_wait_member_wire(
        &self,
        _call: crate::results::CallName,
        _specs: &crate::registry::CallSpecs,
    ) -> Result<horsies_core::operations::wire::context::request_members::WaitMemberWire, InvalidCall>
    {
        Ok(crate::calls_durable::pending_handle_wire(self))
    }

    fn decode_first(
        &self,
        answer: horsies_core::host::WaitFirstAnswer,
        _codec: &dyn horsies_core::values::ValueCodec,
    ) -> A {
        match answer {
            horsies_core::host::WaitFirstAnswer::StepEnded { outcome, .. } => {
                self.decode_outcome(outcome)
            }
            other => crate::link::defect(
                "wait_first".to_owned(),
                format!("pending member received non-step answer {other:?}"),
            ),
        }
    }

    fn decode_all_item(
        &self,
        answer: horsies_core::host::WaitAllMemberAnswer,
        _codec: &dyn horsies_core::values::ValueCodec,
    ) -> A {
        match answer {
            horsies_core::host::WaitAllMemberAnswer::Step(outcome) => self.decode_outcome(outcome),
            other => crate::link::defect(
                "wait_all".to_owned(),
                format!("pending member received non-step answer {other:?}"),
            ),
        }
    }
}
impl<A> AnyWaitMember for Pending<A> {
    type Answer = A;
}

/// A signal that a wait took. Reply with `ctx.reply(&received, value)`.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct SignalReceived<P, R> {
    pub payload: P,
    pub match_key: Option<String>,
    pub sent_at: DateTime<Utc>,
    pub(crate) core: horsies_core::host::ReceivedSignal,
    reply: PhantomData<fn() -> R>,
}

impl<P, R> SignalReceived<P, R> {
    pub(crate) fn of_core(
        payload: P,
        core: horsies_core::host::ReceivedSignal,
    ) -> SignalReceived<P, R> {
        SignalReceived {
            payload,
            match_key: core.match_key.clone(),
            sent_at: core.sent_at,
            core,
            reply: PhantomData,
        }
    }
}

/// A wait took the run's end request. If the run has not ended at `window_ends_at`, it ends cancelled.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct EndRequested {
    pub requested_at: DateTime<Utc>,
    pub window_ends_at: DateTime<Utc>,
    pub reason: String,
}

impl EndRequested {
    pub(crate) fn of_core(core: horsies_core::host::EndRequested) -> EndRequested {
        EndRequested {
            requested_at: core.requested_at,
            window_ends_at: core.window_ends_at,
            reason: core.reason,
        }
    }

    pub fn end_run_cancelled<T, E>(&self) -> WorkflowResult<T, E> {
        WorkflowResult::CancelledByEndRequest(EndRunCancelled {
            requested_at: self.requested_at,
        })
    }
}

/// The `until` bound of a wait came first.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct TimeReached {
    pub reached_at: DateTime<Utc>,
}

/// The cancelled end that an end request asked for. `EndRequested::end_run_cancelled` wraps it in `WorkflowResult::CancelledByEndRequest`.
#[derive(Debug, Clone)]
pub struct EndRunCancelled {
    requested_at: DateTime<Utc>,
}

/// The roll-over of a long-lived run into a fresh record with the same run id. Only `new_segment` makes it.
#[derive(Debug, Clone)]
pub struct NewSegment {
    pub(crate) carry_bytes: Vec<u8>,
    pub(crate) target_version: Option<i16>,
}

impl NewSegment {
    pub(crate) fn of_parts(carry_bytes: Vec<u8>, target_version: Option<i16>) -> NewSegment {
        NewSegment {
            carry_bytes,
            target_version,
        }
    }
}

/// What a durable function body returns.
#[derive(Debug, Clone)]
pub enum WorkflowResult<T, E> {
    Completed(T),
    Failed(E),
    CancelledByEndRequest(EndRunCancelled),
    NewSegment(NewSegment),
}

/// Why `ChangeOf::end` answered with no end: a recorded value over the maximum, a target that runs inside a wake-up,
/// an erased value, or a refusal of the read.
#[derive(Debug, Clone)]
pub enum ChangeOfEndError {
    RunEndedValueTooLarge(RunEndedValueTooLarge),
    WaitTargetRunsInsideWakeUp(WaitTargetRunsInsideWakeUp),
    ValueErased(ValueErased),
    Refused(RecordedReadRefusal),
}

/// Why `ChangeOf::state` (or the target check of `ChangeOf::published`) was refused: the target runs inside a wake-up,
/// or the read was refused.
#[derive(Debug, Clone)]
pub enum ChangeOfStateError {
    WaitTargetRunsInsideWakeUp(WaitTargetRunsInsideWakeUp),
    Refused(RecordedReadRefusal),
}

refusal_enum!(ChangeOfStateError {
    WaitTargetRunsInsideWakeUp,
    Refused
});

/// Why `ChangeOf::state_after` or `ChangeOf::published_after` answered with no change: the token belongs to another
/// run, the target runs inside a wake-up, or the read was refused.
#[derive(Debug, Clone)]
pub enum ChangeOfAfterError {
    TokenOfAnotherRun(TokenOfAnotherRun),
    WaitTargetRunsInsideWakeUp(WaitTargetRunsInsideWakeUp),
    Refused(RecordedReadRefusal),
}

refusal_enum!(ChangeOfAfterError {
    TokenOfAnotherRun,
    WaitTargetRunsInsideWakeUp,
    Refused
});

/// Why `ChangeOf::reply` answered with no reply: none can come, the receiver was dropped by retention, or the value was erased.
#[derive(Debug, Clone)]
pub enum ChangeOfReplyError {
    ReplyNotComing(ReplyNotComing),
    RunDroppedByRetention(RunDroppedByRetention),
    ValueErased(ValueErased),
}

/// Waits of a durable function on another run: its end, its state, a published value, a reply.
#[derive(Debug, Clone, Copy)]
pub struct ChangeOf;

impl ChangeOf {
    /// Waits for `run` to end. Task runs return `Result<T, StepError<E>>` (no `EndJoinNotMet`); workflow runs return `RunEnd<T, E>`.
    pub fn end<R: RunRef>(run: &R) -> WaitMember<Result<R::End, ChangeOfEndError>> {
        run.change_of_end()
    }
    /// Returns a workflow run's current state immediately with its change token. A task run has no state wait: wait for
    /// its end (`ChangeOf::end`) or a published value (`ChangeOf::published`).
    pub fn state<In, T, E>(
        run: &WorkflowRunRef<In, T, E>,
    ) -> WaitMember<Result<Seen<WorkflowRunState>, ChangeOfStateError>> {
        crate::calls_durable::change_of_workflow_state(run)
    }
    /// Waits for a workflow run's next state change after `after`.
    pub fn state_after<In, T, E>(
        run: &WorkflowRunRef<In, T, E>,
        after: ChangeToken,
    ) -> WaitMember<Result<Seen<WorkflowRunState>, ChangeOfAfterError>> {
        crate::calls_durable::change_of_workflow_state_after(run, &after)
    }
    /// Returns the latest published value immediately if one exists, or waits for the first publication.
    pub fn published<R: RunRef, V: Value>(
        run: &R,
        value: PublishedValue<V>,
    ) -> WaitMember<Result<Seen<V>, ValueReadError<ChangeOfStateError>>> {
        run.change_of_published(value)
    }
    /// Waits for the next published value after `after`.
    pub fn published_after<R: RunRef, V: Value>(
        run: &R,
        value: PublishedValue<V>,
        after: ChangeToken,
    ) -> WaitMember<Result<Seen<V>, ValueReadError<ChangeOfAfterError>>> {
        run.change_of_published_after(value, after)
    }
    /// Waits for the reply to a sent signal whose reply type crosses the wire.
    pub fn reply<R: Value>(sent: &SignalSent<R>) -> WaitMember<Result<R, ChangeOfReplyError>> {
        crate::calls_durable::change_of_reply(sent)
    }
}

/// The members of a `wait_first` (or `wait_all_until` / `wait_all_or_signal`) call: a tuple of 1 to 8 members.
pub trait WaitFirstMembers:
    sealed::WaitFirstMembersOps<FirstAnswer = Self::Answer, AllTupleAnswers = Self::AllAnswers>
{
    type Answer;
    type AllAnswers;
}

/// The members of `wait_all` and `stop_steps`: a tuple of 1 to 8 [`Pending`]s; `wait_all` answers a tuple of their ends.
pub trait WaitAllMembers: sealed::WaitAllMembersOps<TupleAnswers = Self::Answers> {
    type Answers;
}

macro_rules! first_of {
    ($name:ident { $($idx:tt => $variant:ident: $param:ident),+ }) => {
        /// The answer of a `wait_first`: the member that came first, or the `until` bound.
        #[derive(Debug)]
        pub enum $name<$($param),+> {
            $($variant($param),)+
            TimeReached(TimeReached),
        }
        impl<$($param: AnyWaitMember),+> sealed::WaitFirstMembersOps for ($($param,)+) {
            type FirstAnswer = $name<$($param::Answer),+>;
            type AllTupleAnswers = ($($param::Answer,)+);

            fn to_wait_wires(
                &self,
                call: crate::results::CallName,
                specs: &crate::registry::CallSpecs,
            ) -> Result<Vec<horsies_core::operations::wire::context::request_members::WaitMemberWire>, InvalidCall> {
                Ok(vec![$(self.$idx.to_wait_member_wire(call, specs)?,)+])
            }

            fn decode_wait_first(
                &self,
                answer: horsies_core::host::WaitFirstAnswer,
                codec: &dyn horsies_core::values::ValueCodec,
            ) -> Self::FirstAnswer {
                match answer {
                    horsies_core::host::WaitFirstAnswer::TimeReached { reached_at } => {
                        $name::TimeReached(TimeReached { reached_at })
                    }
                    other => {
                        let member = match &other {
                            horsies_core::host::WaitFirstAnswer::StepEnded { member, .. }
                            | horsies_core::host::WaitFirstAnswer::SignalReceived { member, .. }
                            | horsies_core::host::WaitFirstAnswer::EndRequested { member, .. }
                            | horsies_core::host::WaitFirstAnswer::Changed { member, .. } => *member,
                            horsies_core::host::WaitFirstAnswer::TimeReached { .. } => unreachable!(),
                        };
                        match member {
                            $($idx => $name::$variant(self.$idx.decode_first(other, codec)),)+
                            out_of_range => crate::link::defect(
                                "wait_first".to_owned(),
                                format!("wait_first member index {out_of_range} out of range"),
                            ),
                        }
                    }
                }
            }

            fn decode_wait_all_tuple(
                &self,
                answers: Vec<horsies_core::host::WaitAllMemberAnswer>,
                codec: &dyn horsies_core::values::ValueCodec,
            ) -> Self::AllTupleAnswers {
                let mut iter = answers.into_iter();
                ($(
                    self.$idx.decode_all_item(
                        iter.next().unwrap_or_else(|| crate::link::defect(
                            "wait_all".to_owned(),
                            "wait_all returned fewer answers than members".to_owned(),
                        )),
                        codec,
                    ),
                )+)
            }
        }
        impl<$($param: AnyWaitMember),+> WaitFirstMembers for ($($param,)+) {
            type Answer = $name<$($param::Answer),+>;
            type AllAnswers = ($($param::Answer,)+);
        }
        impl<$($param),+> sealed::WaitAllMembersOps for ($(Pending<$param>,)+) {
            type TupleAnswers = ($($param,)+);

            fn handles(&self) -> Vec<horsies_core::host::DurableHandle> {
                vec![$(self.$idx.core_handle(),)+]
            }

            fn to_pending_wires(&self) -> Vec<horsies_core::operations::wire::context::request_members::WaitMemberWire> {
                vec![$(crate::calls_durable::pending_handle_wire(&self.$idx),)+]
            }

            fn decode_pending_tuple(
                &self,
                answers: Vec<horsies_core::host::WaitAllMemberAnswer>,
            ) -> Self::TupleAnswers {
                let mut iter = answers.into_iter();
                ($(
                    match iter.next() {
                        Some(horsies_core::host::WaitAllMemberAnswer::Step(outcome)) => {
                            self.$idx.decode_outcome(outcome)
                        }
                        other => crate::link::defect(
                            "wait_all".to_owned(),
                            format!("wait_all pending member got {other:?}"),
                        ),
                    },
                )+)
            }
        }
        impl<$($param),+> WaitAllMembers for ($(Pending<$param>,)+) {
            type Answers = ($($param,)+);
        }
    };
}

first_of!(FirstOf1 { 0 => First: A });
first_of!(FirstOf2 {
    0 => First: A,
    1 => Second: B
});
first_of!(FirstOf3 {
    0 => First: A,
    1 => Second: B,
    2 => Third: C
});
first_of!(FirstOf4 {
    0 => First: A,
    1 => Second: B,
    2 => Third: C,
    3 => Fourth: D
});
first_of!(FirstOf5 {
    0 => First: A,
    1 => Second: B,
    2 => Third: C,
    3 => Fourth: D,
    4 => Fifth: E
});
first_of!(FirstOf6 {
    0 => First: A,
    1 => Second: B,
    2 => Third: C,
    3 => Fourth: D,
    4 => Fifth: E,
    5 => Sixth: F
});
first_of!(FirstOf7 {
    0 => First: A,
    1 => Second: B,
    2 => Third: C,
    3 => Fourth: D,
    4 => Fifth: E,
    5 => Sixth: F,
    6 => Seventh: G
});
first_of!(FirstOf8 {
    0 => First: A,
    1 => Second: B,
    2 => Third: C,
    3 => Fourth: D,
    4 => Fifth: E,
    5 => Sixth: F,
    6 => Seventh: G,
    7 => Eighth: H
});

// ---------------------------------------------------------------------------------------------------------------------
// Durable functions
// ---------------------------------------------------------------------------------------------------------------------

/// How a step (a task run of a durable function) ended when it did not complete. A run end, not a refusal.
#[derive(Debug, Clone)]
pub enum StepError<E> {
    Failed(E),
    SystemFailure(SystemFailure),
    Cancelled(Cancelled),
    DeadlinePassed(DeadlinePassed),
}

impl<E: std::fmt::Debug> std::fmt::Display for StepError<E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            StepError::Failed(error) => write!(f, "step failed: {error:?}"),
            StepError::SystemFailure(failure) => {
                write!(
                    f,
                    "step system failure ({:?}): {}",
                    failure.code, failure.detail
                )
            }
            StepError::Cancelled(cancelled) => {
                write!(f, "step cancelled ({:?})", cancelled.cause)
            }
            StepError::DeadlinePassed(passed) => {
                write!(
                    f,
                    "step deadline passed ({:?}) at {}",
                    passed.cause, passed.ended_at
                )
            }
        }
    }
}

impl<E: std::fmt::Debug> std::error::Error for StepError<E> {}

/// The refusals of a recorded read of another run by its ref (a deployment cause quarantines the run instead).
#[derive(Debug, Clone)]
pub enum RecordedReadRefusal {
    RunNotFound(RunNotFound),
    RunDroppedByRetention(RunDroppedByRetention),
    RunNotFoundMayStillCommit(RunNotFoundMayStillCommit),
    RunOfAnotherDefinition(RunOfAnotherDefinition),
    InvalidCall(InvalidCall),
}

refusal_enum!(RecordedReadRefusal {
    RunNotFound,
    RunDroppedByRetention,
    RunNotFoundMayStillCommit,
    RunOfAnotherDefinition,
    InvalidCall
});

/// The refusals of a recorded send or start with no key.
#[derive(Debug, Clone)]
pub enum RecordedCallError {
    RunLimitFull(RunLimitFull),
    InvalidCall(InvalidCall),
}

refusal_enum!(RecordedCallError {
    RunLimitFull,
    InvalidCall
});

/// The refusals of a recorded send or start with an idempotency key.
#[derive(Debug, Clone)]
pub enum KeyedRecordedCallError {
    KeyConflict(KeyConflict),
    RunLimitFull(RunLimitFull),
    InvalidCall(InvalidCall),
}

refusal_enum!(KeyedRecordedCallError {
    KeyConflict,
    RunLimitFull,
    InvalidCall
});

/// The refusals of a recorded signal.
#[derive(Debug, Clone)]
pub enum RecordedSignalError {
    RunNotFound(RunNotFound),
    RunDroppedByRetention(RunDroppedByRetention),
    RunNotFoundMayStillCommit(RunNotFoundMayStillCommit),
    RunOfAnotherDefinition(RunOfAnotherDefinition),
    SignalRefusedWorkflowRunEnding(SignalRefusedWorkflowRunEnding),
    RunAlreadyEnded(RunAlreadyEnded),
    SignalBufferFull(SignalBufferFull),
    SignalDedupKeyConflict(SignalDedupKeyConflict),
    InvalidCall(InvalidCall),
}

refusal_enum!(RecordedSignalError {
    RunNotFound,
    RunDroppedByRetention,
    RunNotFoundMayStillCommit,
    RunOfAnotherDefinition,
    SignalRefusedWorkflowRunEnding,
    RunAlreadyEnded,
    SignalBufferFull,
    SignalDedupKeyConflict,
    InvalidCall
});

/// The refusals of a recorded `signal_or_start` (no lost reply, no deployment or transient error).
#[derive(Debug, Clone)]
pub enum RecordedSignalOrStartError {
    KeyConflict(KeyConflict),
    KeyRunEnding(KeyRunEnding),
    KeyRunEndedInsideWindow(KeyRunEndedInsideWindow),
    KeyRunEndedKeyKeptForever(KeyRunEndedKeyKeptForever),
    RunLimitFull(RunLimitFull),
    SignalBufferFull(SignalBufferFull),
    SignalDedupKeyConflict(SignalDedupKeyConflict),
    InvalidCall(InvalidCall),
}

refusal_enum!(RecordedSignalOrStartError {
    KeyConflict,
    KeyRunEnding,
    KeyRunEndedInsideWindow,
    KeyRunEndedKeyKeptForever,
    RunLimitFull,
    SignalBufferFull,
    SignalDedupKeyConflict,
    InvalidCall
});

/// What a child run does when its parent ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChildAtParentEnd {
    Cancel,
    KeepRunning,
}

/// `signal_or_start` signaled the key's open run or started one with the signal. `started`: it started the run.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct SignaledOrStarted<R, S> {
    pub run: R,
    pub started: bool,
    pub signal: S,
}

/// The context of an `async fn` durable function body. Every call is recorded; a replay gives the recorded answer. The
/// body must not read the clock, randomness, files, the network or the database directly (`horsies check` scans).
#[derive(Debug)]
pub struct WorkflowContext {
    pub(crate) inner: crate::calls_durable::DurableInner,
}

impl WorkflowContext {
    pub(crate) fn new(
        handle: horsies_core::host::DurableContextHandle,
        specs: std::sync::Arc<crate::registry::CallSpecs>,
        codec: std::sync::Arc<dyn horsies_core::values::ValueCodec>,
        workflow_name: &'static str,
        suspend_mode: crate::calls_durable::SuspendMode,
    ) -> WorkflowContext {
        WorkflowContext {
            inner: crate::calls_durable::DurableInner::new(
                handle,
                specs,
                codec,
                workflow_name,
                suspend_mode,
            ),
        }
    }

    pub(crate) fn end_run_cancelled_slot(
        &self,
    ) -> std::sync::Arc<std::sync::Mutex<Option<horsies_core::host::EndRunCancelled>>> {
        std::sync::Arc::clone(&self.inner.end_run_cancelled)
    }

    /// Runs a task as a queued step (its call carries the deadline and priority) and waits for its end.
    pub async fn run_step<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: TaskCall<In, T, E>,
    ) -> Result<T, StepError<E>> {
        crate::calls_durable::run_step(&self.inner, call, std::iter::empty()).await
    }
    /// As `run_step`, with 1 to 8 end hooks that start when the step ends.
    pub async fn run_step_with_end_hooks<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: TaskCall<In, T, E>,
        hooks: impl IntoIterator<Item = EndHook<StepEndHookInput<In, T, E>>>,
    ) -> Result<T, StepError<E>> {
        crate::calls_durable::run_step(&self.inner, call, hooks).await
    }
    /// Starts a queued step without waiting; wait on the returned [`Pending`] handle.
    pub async fn start_step<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: TaskCall<In, T, E>,
    ) -> Pending<Result<T, StepError<E>>> {
        crate::calls_durable::start_step(&self.inner, call, std::iter::empty()).await
    }
    /// As `start_step`, with 1 to 8 end hooks.
    pub async fn start_step_with_end_hooks<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: TaskCall<In, T, E>,
        hooks: impl IntoIterator<Item = EndHook<StepEndHookInput<In, T, E>>>,
    ) -> Pending<Result<T, StepError<E>>> {
        crate::calls_durable::start_step(&self.inner, call, hooks).await
    }
    /// Runs a short task in the wake-up's own seat, with no queue round trip (isolated or limited tasks are refused by
    /// `horsies check`). Its call (`Task::inline_call`) has no deadline and no priority.
    pub async fn run_inline_step<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: InlineStepCall<In, T, E>,
    ) -> Result<T, StepError<E>> {
        crate::calls_durable::run_inline_step(&self.inner, call, std::iter::empty()).await
    }
    /// As `run_inline_step`, with 1 to 8 end hooks.
    pub async fn run_inline_step_with_end_hooks<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: InlineStepCall<In, T, E>,
        hooks: impl IntoIterator<Item = EndHook<StepEndHookInput<In, T, E>>>,
    ) -> Result<T, StepError<E>> {
        crate::calls_durable::run_inline_step(&self.inner, call, hooks).await
    }
    /// Reads/writes tables sharing the horsies database and records the step in one transaction, exactly once.
    pub async fn run_database_step<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: DatabaseStepCall<In, T, E>,
    ) -> Result<T, StepError<E>> {
        crate::calls_durable::run_database_step(&self.inner, call, std::iter::empty()).await
    }
    /// As `run_database_step`, with 1 to 8 end hooks.
    pub async fn run_database_step_with_end_hooks<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: DatabaseStepCall<In, T, E>,
        hooks: impl IntoIterator<Item = EndHook<StepEndHookInput<In, T, E>>>,
    ) -> Result<T, StepError<E>> {
        crate::calls_durable::run_database_step(&self.inner, call, hooks).await
    }
    /// Runs a child workflow (cancelled if this parent ends) and waits for its end.
    pub async fn run_child<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: WorkflowCall<In, T, E>,
    ) -> RunEnd<T, E> {
        crate::calls_durable::run_child(&self.inner, call, std::iter::empty()).await
    }
    /// As `run_child`, with 1 to 8 end hooks (hook error type is `ChildError<E>` to cover `EndJoinNotMet`).
    pub async fn run_child_with_end_hooks<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: WorkflowCall<In, T, E>,
        hooks: impl IntoIterator<Item = EndHook<StepEndHookInput<In, T, ChildError<E>>>>,
    ) -> RunEnd<T, E> {
        crate::calls_durable::run_child(&self.inner, call, hooks).await
    }
    /// Starts a child workflow without waiting; `when_parent_ends` sets whether it cancels or keeps running if this parent ends.
    pub async fn start_child<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: WorkflowCall<In, T, E>,
        when_parent_ends: ChildAtParentEnd,
    ) -> Pending<RunEnd<T, E>> {
        crate::calls_durable::start_child(&self.inner, call, when_parent_ends, std::iter::empty())
            .await
    }
    /// As `start_child`, with 1 to 8 end hooks (hook error type is `ChildError<E>`).
    pub async fn start_child_with_end_hooks<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: WorkflowCall<In, T, E>,
        when_parent_ends: ChildAtParentEnd,
        hooks: impl IntoIterator<Item = EndHook<StepEndHookInput<In, T, ChildError<E>>>>,
    ) -> Pending<RunEnd<T, E>> {
        crate::calls_durable::start_child(&self.inner, call, when_parent_ends, hooks).await
    }
    /// Sends a task run that lives outside this run; the run does not wait for it. Recorded.
    pub async fn send<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: TaskCall<In, T, E>,
    ) -> Result<Sent<TaskRunRef<In, T, E>>, RecordedCallError> {
        crate::calls_durable::send(&self.inner, call).await
    }
    pub async fn send_keyed<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: TaskCall<In, T, E>,
        key: Once,
    ) -> Result<Sent<TaskRunRef<In, T, E>>, KeyedRecordedCallError> {
        crate::calls_durable::send_keyed(&self.inner, call, key).await
    }
    pub async fn start<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: WorkflowCall<In, T, E>,
    ) -> Result<Started<WorkflowRunRef<In, T, E>>, RecordedCallError> {
        crate::calls_durable::start(&self.inner, call).await
    }
    pub async fn start_keyed<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: WorkflowCall<In, T, E>,
        key: Once,
    ) -> Result<Started<WorkflowRunRef<In, T, E>>, KeyedRecordedCallError> {
        crate::calls_durable::start_keyed(&self.inner, call, key).await
    }
    pub async fn signal<In, T, E, P: Value, R: Send + 'static>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        signal: SignalCall<P, R>,
    ) -> Result<SignalSent<R>, RecordedSignalError> {
        crate::calls_durable::signal(&self.inner, run, signal).await
    }
    /// Signals the key's open run, or starts a run with the key and the signal, in one transaction. Recorded.
    pub async fn signal_or_start<
        In: Value,
        T: Value,
        E: HorsiesError,
        P: Value,
        R: Send + 'static,
    >(
        &self,
        call: WorkflowCall<In, T, E>,
        key: Once,
        signal: SignalCall<P, R>,
    ) -> Result<
        SignaledOrStarted<WorkflowRunRef<In, T, E>, SignalSent<R>>,
        RecordedSignalOrStartError,
    > {
        crate::calls_durable::signal_or_start(&self.inner, call, key, signal).await
    }
    pub async fn state<R: RunRef>(&self, run: &R) -> Result<R::State, RecordedReadRefusal> {
        run.state_in_durable(&self.inner).await
    }
    pub async fn published<R: RunRef, V: Value>(
        &self,
        run: &R,
        value: PublishedValue<V>,
    ) -> Result<Option<V>, ValueReadError<RecordedReadRefusal>> {
        run.published_in_durable(&self.inner, value).await
    }
    /// Publishes the latest value of a declared name. Over the protocol hard maximum: `ValueTooLarge`; over
    /// `Cluster::stored_value_limit_bytes`: the run is quarantined.
    pub async fn publish<V: Value>(
        &self,
        value: PublishedValue<V>,
        current: V,
    ) -> Result<(), InvalidCall> {
        crate::calls_durable::publish(&self.inner, value, current).await
    }
    /// Sends the reply to a received signal; the first reply stays (`SignalAlreadyReplied` on a duplicate).
    pub async fn reply<P, R: Value>(
        &self,
        received: &SignalReceived<P, R>,
        value: R,
    ) -> Result<(), SignalAlreadyReplied> {
        crate::calls_durable::reply(&self.inner, received, value).await
    }
    /// Waits for the first member that comes, or for `until` (a `Duration` from now, or a timestamp; no maximum).
    /// A wait never stops work: remaining members stay as they are.
    pub async fn wait_first<M: WaitFirstMembers>(
        &self,
        members: M,
        until: impl TimeBound,
    ) -> M::Answer {
        let wires = match members.to_wait_wires(crate::results::CallName::Wait, &self.inner.specs) {
            Ok(wires) => wires,
            Err(invalid) => crate::link::defect("wait_first".to_owned(), invalid.detail),
        };
        let answer = crate::calls_durable::run_wait_first(
            &self.inner,
            wires,
            crate::definitions::bound_of(&until),
        )
        .await;
        members.decode_wait_first(answer, self.inner.codec.as_ref())
    }
    /// Waits for every pending member (1 to 8); answers their ends in order.
    pub async fn wait_all<M: WaitAllMembers>(&self, pending: M) -> M::Answers {
        let wires = pending.to_pending_wires();
        let answer = crate::calls_durable::run_wait_all(&self.inner, wires, Vec::new(), None).await;
        match answer {
            horsies_core::host::WaitAllAnswer::AllEnded { members } => {
                pending.decode_pending_tuple(members)
            }
            other => crate::link::defect(
                "wait_all".to_owned(),
                format!("unbounded wait_all returned {other:?}"),
            ),
        }
    }
    /// Waits for every member (1 to 8 `Pending` or `ChangeOf` waits), or stops when `until` passes. Never stops remaining work.
    pub async fn wait_all_until<M: WaitFirstMembers>(
        &self,
        members: M,
        until: impl TimeBound,
    ) -> FirstOf1<M::AllAnswers> {
        let wires = match members.to_wait_wires(crate::results::CallName::Wait, &self.inner.specs) {
            Ok(wires) => wires,
            Err(invalid) => crate::link::defect("wait_all_until".to_owned(), invalid.detail),
        };
        let answer = crate::calls_durable::run_wait_all(
            &self.inner,
            wires,
            Vec::new(),
            Some(crate::definitions::bound_of(&until)),
        )
        .await;
        match answer {
            horsies_core::host::WaitAllAnswer::AllEnded { members: answers } => {
                FirstOf1::First(members.decode_wait_all_tuple(answers, self.inner.codec.as_ref()))
            }
            horsies_core::host::WaitAllAnswer::TimeReached { reached_at } => {
                FirstOf1::TimeReached(TimeReached { reached_at })
            }
            other => crate::link::defect(
                "wait_all_until".to_owned(),
                format!("wait_all_until returned unexpected answer {other:?}"),
            ),
        }
    }
    /// Waits for every member (1 to 8 `Pending` or `ChangeOf` waits), or stops early when `early` (such as `EndRequest::arrival()`) arrives or `until` passes.
    pub async fn wait_all_or_signal<M: WaitFirstMembers, S>(
        &self,
        members: M,
        early: WaitMember<S>,
        until: impl TimeBound,
    ) -> FirstOf2<M::AllAnswers, S> {
        let wires = match members.to_wait_wires(crate::results::CallName::Wait, &self.inner.specs) {
            Ok(wires) => wires,
            Err(invalid) => crate::link::defect("wait_all_or_signal".to_owned(), invalid.detail),
        };
        let early_wire = match crate::calls_durable::early_signal_wire_of(
            crate::results::CallName::Wait,
            &early.kind,
        ) {
            Ok(wire) => wire,
            Err(invalid) => crate::link::defect("wait_all_or_signal".to_owned(), invalid.detail),
        };
        let answer = crate::calls_durable::run_wait_all(
            &self.inner,
            wires,
            vec![early_wire],
            Some(crate::definitions::bound_of(&until)),
        )
        .await;
        match answer {
            horsies_core::host::WaitAllAnswer::AllEnded { members: answers } => {
                FirstOf2::First(members.decode_wait_all_tuple(answers, self.inner.codec.as_ref()))
            }
            other => match crate::calls_durable::decode_early_member(&early.decoder, other) {
                Ok(signal) => FirstOf2::Second(signal),
                Err(reached) => FirstOf2::TimeReached(reached),
            },
        }
    }
    /// Waits for every pending member of one type (1 to 10,000).
    pub async fn wait_all_list<A>(&self, pending: Vec<Pending<A>>) -> Vec<A> {
        let wires = pending
            .iter()
            .map(crate::calls_durable::pending_handle_wire)
            .collect();
        let answer = crate::calls_durable::run_wait_all(&self.inner, wires, Vec::new(), None).await;
        match answer {
            horsies_core::host::WaitAllAnswer::AllEnded { members } => pending
                .iter()
                .zip(members)
                .map(|(item, ans)| match ans {
                    horsies_core::host::WaitAllMemberAnswer::Step(outcome) => {
                        item.decode_outcome(outcome)
                    }
                    other => crate::link::defect(
                        "wait_all_list".to_owned(),
                        format!("wait_all_list pending item got {other:?}"),
                    ),
                })
                .collect(),
            other => crate::link::defect(
                "wait_all_list".to_owned(),
                format!("unbounded wait_all_list returned {other:?}"),
            ),
        }
    }
    /// As `wait_all_list` (1 to 10,000), bounded by `until`. Never stops remaining work.
    pub async fn wait_all_list_until<A>(
        &self,
        pending: Vec<Pending<A>>,
        until: impl TimeBound,
    ) -> FirstOf1<Vec<A>> {
        let wires = pending
            .iter()
            .map(crate::calls_durable::pending_handle_wire)
            .collect();
        let answer = crate::calls_durable::run_wait_all(
            &self.inner,
            wires,
            Vec::new(),
            Some(crate::definitions::bound_of(&until)),
        )
        .await;
        match answer {
            horsies_core::host::WaitAllAnswer::AllEnded { members } => FirstOf1::First(
                pending
                    .iter()
                    .zip(members)
                    .map(|(item, ans)| match ans {
                        horsies_core::host::WaitAllMemberAnswer::Step(outcome) => {
                            item.decode_outcome(outcome)
                        }
                        other => crate::link::defect(
                            "wait_all_list_until".to_owned(),
                            format!("wait_all_list_until pending item got {other:?}"),
                        ),
                    })
                    .collect(),
            ),
            horsies_core::host::WaitAllAnswer::TimeReached { reached_at } => {
                FirstOf1::TimeReached(TimeReached { reached_at })
            }
            other => crate::link::defect(
                "wait_all_list_until".to_owned(),
                format!("wait_all_list_until returned unexpected answer {other:?}"),
            ),
        }
    }
    /// As `wait_all_list` (1 to 10,000), stopping early when `early` arrives or `until` passes. Never stops remaining work.
    pub async fn wait_all_list_or_signal<A, S>(
        &self,
        pending: Vec<Pending<A>>,
        early: WaitMember<S>,
        until: impl TimeBound,
    ) -> FirstOf2<Vec<A>, S> {
        let wires = pending
            .iter()
            .map(crate::calls_durable::pending_handle_wire)
            .collect();
        let early_wire = match crate::calls_durable::early_signal_wire_of(
            crate::results::CallName::Wait,
            &early.kind,
        ) {
            Ok(wire) => wire,
            Err(invalid) => {
                crate::link::defect("wait_all_list_or_signal".to_owned(), invalid.detail)
            }
        };
        let answer = crate::calls_durable::run_wait_all(
            &self.inner,
            wires,
            vec![early_wire],
            Some(crate::definitions::bound_of(&until)),
        )
        .await;
        match answer {
            horsies_core::host::WaitAllAnswer::AllEnded { members } => FirstOf2::First(
                pending
                    .iter()
                    .zip(members)
                    .map(|(item, ans)| match ans {
                        horsies_core::host::WaitAllMemberAnswer::Step(outcome) => {
                            item.decode_outcome(outcome)
                        }
                        other => crate::link::defect(
                            "wait_all_list_or_signal".to_owned(),
                            format!("wait_all_list_or_signal pending item got {other:?}"),
                        ),
                    })
                    .collect(),
            ),
            other => match crate::calls_durable::decode_early_member(&early.decoder, other) {
                Ok(signal) => FirstOf2::Second(signal),
                Err(reached) => FirstOf2::TimeReached(reached),
            },
        }
    }
    /// Requests cancellation of still-open steps (`StoppedByWorkflowCode`) and child workflows (`CancelledByParent`).
    /// Already-ended items keep their outcome; wait on them if you need each final outcome. 1 to 8 members.
    pub async fn stop_steps<M: WaitAllMembers>(&self, pending: M) {
        crate::calls_durable::stop_steps(&self.inner, pending.handles()).await;
    }
    /// Requests cancellation of a dynamic list of open steps or children (1 to 1,000).
    pub async fn stop_steps_list<A>(&self, items: Vec<Pending<A>>) {
        let handles = items.into_iter().map(|item| item.core_handle()).collect();
        crate::calls_durable::stop_steps(&self.inner, handles).await;
    }
    /// Durable sleep until `until` (a `Duration` from now, or a timestamp; no maximum).
    pub async fn sleep(&self, until: impl TimeBound) {
        crate::calls_durable::sleep(&self.inner, crate::definitions::bound_of(&until)).await;
    }
    /// Runs `compute` once and records its value; a replay returns the recorded value. Use it for non-deterministic
    /// local computation (such as generating a random value). `compute` must not do I/O or call horsies (use a step for
    /// I/O). Refuses `InvalidCall` (`ValueTooLarge`) over the recorded value maximum.
    pub async fn record<V: Value>(
        &self,
        compute: impl FnOnce() -> V + Send,
    ) -> Result<V, InvalidCall> {
        crate::calls_durable::record(&self.inner, compute).await
    }
    /// Recorded current UTC time (deterministic across replays).
    pub async fn now(&self) -> DateTime<Utc> {
        crate::calls_durable::now(&self.inner).await
    }
    /// Recorded random UUID (deterministic across replays).
    pub async fn new_id(&self) -> uuid::Uuid {
        crate::calls_durable::new_id(&self.inner).await
    }
    /// Records and returns whether `patch` applies to this run (old runs keep the old branch; new runs take the new one).
    pub async fn patch_applies(&self, patch: Patch) -> bool {
        crate::calls_durable::patch_applies(&self.inner, patch.name()).await
    }
    /// Remaining steps in the current segment before rolling over with `new_segment`.
    pub fn segment_steps_left(&self) -> u32 {
        crate::calls_durable::segment_steps_left(&self.inner)
    }
    /// Rolls this run over into a fresh segment of durable function `D` (same workflow name; same or another registered
    /// version) with `input`. Wait for or stop all open steps and children first, or this refuses `NewSegmentWithOpenSteps`.
    /// Wrap the returned [`NewSegment`] in `WorkflowResult::NewSegment`.
    pub fn new_segment<D: DurableFunction>(
        &self,
        input: D::Input,
    ) -> Result<NewSegment, NewSegmentWithOpenSteps> {
        crate::calls_durable::new_segment(&self.inner, D::NAME, D::VERSION, &input)
    }
    /// What created this run.
    pub fn origin(&self) -> &Origin {
        &self.inner.origin
    }
    /// Top-level origin of this run's lineage (walking through steps, children, reruns, and end hooks).
    pub fn root_origin(&self) -> &Origin {
        &self.inner.root_origin
    }
    pub async fn cancel<R: RunRef>(
        &self,
        run: &R,
        how: R::CancelHow,
        reason: &str,
    ) -> Result<CommandApplied, RecordedCommandError<R::CancelRefusal>> {
        run.cancel_in_durable(&self.inner, how, reason).await
    }
    pub async fn pause<In, T, E>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        reason: &str,
    ) -> Result<CommandApplied, RecordedCommandError<CommandNotAllowedInState>> {
        crate::calls_durable::pause(&self.inner, run, reason).await
    }
    pub async fn resume<In, T, E>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        reason: &str,
    ) -> Result<CommandApplied, RecordedCommandError<CommandNotAllowedInState>> {
        crate::calls_durable::resume(&self.inner, run, reason).await
    }
    pub async fn unblock<In, T, E>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        quarantine: &QuarantineId,
        reason: &str,
    ) -> Result<CommandApplied, RecordedCommandError<UnblockRefusal>> {
        crate::calls_durable::unblock(&self.inner, run, quarantine, reason).await
    }
    /// Ends the workflow run as `Failed` (`FailedByRun`) and cancels open steps; `running_steps` controls running steps.
    pub async fn fail<In, T, E>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        running_steps: RunningSteps,
        reason: &str,
    ) -> Result<CommandApplied, RecordedCommandError<CommandNotAllowedInState>> {
        crate::calls_durable::fail(&self.inner, run, running_steps, reason).await
    }
    /// Requests end of a durable function run (`window`: > 0, no maximum). Graph runs refuse with `GraphRunRefusesEndRequest`.
    pub async fn request_end<In, T, E>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        window: Duration,
        reason: &str,
    ) -> Result<EndRequestRecorded, RecordedCommandError<RequestEndRefusal>> {
        crate::calls_durable::request_end(&self.inner, run, window, reason).await
    }
    /// Moves an open durable function run to `version` (checked by replay); existing refs stay valid for the same run id.
    pub async fn move_to_version<In, T, E>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        version: u16,
        reason: &str,
    ) -> Result<VersionMoveRecorded, RecordedCommandError<VersionMoveRefusal>> {
        crate::calls_durable::move_to_version(&self.inner, run, version, reason).await
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Graphs
// ---------------------------------------------------------------------------------------------------------------------

/// How a graph node ended, as a node input gets it.
#[derive(Debug, Clone)]
pub enum NodeOutcome<T, E> {
    Completed(T),
    Failed(E),
    SystemFailure(SystemFailure),
    Cancelled(Cancelled),
    DeadlinePassed(DeadlinePassed),
    NodeSkipped(NodeSkipped),
}

impl<T: Serialize, E: Send + Sync + 'static> Serialize for NodeOutcome<T, E> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        crate::error_codec::serialize_node_outcome(self, serializer)
    }
}

impl<'de, T: Deserialize<'de>, E: Send + Sync + 'static> Deserialize<'de> for NodeOutcome<T, E> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        crate::error_codec::deserialize_node_outcome(deserializer)
    }
}

/// The error side of a child node: the child's declared error, or its graph's end join not met.
#[derive(Debug, Clone)]
pub enum ChildError<E> {
    Failed(E),
    EndJoinNotMet(EndJoinNotMet),
}

/// A node of a graph that is being built.
pub trait Node: sealed::Sealed + sealed::NodeOps {
    fn id(&self) -> &str;
}

/// A node that runs a task or a child workflow. A child node's error side is [`ChildError`].
#[derive(Debug)]
pub struct WorkNode<T, E> {
    builder_id: u64,
    step_seq: i32,
    id: String,
    types: PhantomData<fn() -> (T, E)>,
}

impl<T, E> WorkNode<T, E> {
    pub(crate) fn new(builder_id: u64, step_seq: i32, id: String) -> WorkNode<T, E> {
        WorkNode {
            builder_id,
            step_seq,
            id,
            types: PhantomData,
        }
    }

    pub(crate) fn builder_id(&self) -> u64 {
        self.builder_id
    }

    pub(crate) fn step_seq(&self) -> i32 {
        self.step_seq
    }

    pub(crate) fn node_id(&self) -> &str {
        &self.id
    }

    /// A stand-in for the node's value, only for a field of another node's input.
    pub fn value(&self) -> T {
        crate::link::defect("graph node value".to_owned(), "a node value placeholder cannot be built in Rust: the owner decides its form at the end-API review".to_owned())
    }
    /// A stand-in for the node's outcome, only for a field of another node's input.
    pub fn outcome(&self) -> NodeOutcome<T, E> {
        crate::error_codec::placeholder_outcome(self.builder_id, self.step_seq)
    }
}

/// A node that waits for one signal (no reply) or for `until`. If `until` passes before a matching signal arrives, the
/// node fails (`BuiltInCode::SignalWaitTimedOut`); downstream nodes using `value()` are `NodeSkipped` while `.ended()` joins proceed.
#[derive(Debug)]
pub struct SignalWaitNode<P> {
    builder_id: u64,
    step_seq: i32,
    id: String,
    payload: PhantomData<fn() -> P>,
}

impl<P> SignalWaitNode<P> {
    pub(crate) fn new(builder_id: u64, step_seq: i32, id: String) -> SignalWaitNode<P> {
        SignalWaitNode {
            builder_id,
            step_seq,
            id,
            payload: PhantomData,
        }
    }

    /// A stand-in for the signal's payload, only for a field of another node's input (runs only if the signal arrived before `until`).
    pub fn value(&self) -> P {
        crate::link::defect("graph node value".to_owned(), "a node value placeholder cannot be built in Rust: the owner decides its form at the end-API review".to_owned())
    }
}

/// A node that waits until a time.
#[derive(Debug)]
pub struct SleepNode {
    builder_id: u64,
    step_seq: i32,
    id: String,
}

impl SleepNode {
    pub(crate) fn new(builder_id: u64, step_seq: i32, id: String) -> SleepNode {
        SleepNode {
            builder_id,
            step_seq,
            id,
        }
    }
}

/// A node that holds a join and runs no work. It completes when its join holds.
#[derive(Debug)]
pub struct JoinNode {
    builder_id: u64,
    step_seq: i32,
    id: String,
}

impl JoinNode {
    pub(crate) fn new(builder_id: u64, step_seq: i32, id: String) -> JoinNode {
        JoinNode {
            builder_id,
            step_seq,
            id,
        }
    }
}

impl<T, E> sealed::Sealed for WorkNode<T, E> {}
impl<T, E> sealed::NodeOps for WorkNode<T, E> {
    fn node_ref(&self) -> (u64, i32) {
        (self.builder_id, self.step_seq)
    }
}
impl<T, E> Node for WorkNode<T, E> {
    fn id(&self) -> &str {
        &self.id
    }
}
impl<P> sealed::Sealed for SignalWaitNode<P> {}
impl<P> sealed::NodeOps for SignalWaitNode<P> {
    fn node_ref(&self) -> (u64, i32) {
        (self.builder_id, self.step_seq)
    }
}
impl<P> Node for SignalWaitNode<P> {
    fn id(&self) -> &str {
        &self.id
    }
}
impl sealed::Sealed for SleepNode {}
impl sealed::NodeOps for SleepNode {
    fn node_ref(&self) -> (u64, i32) {
        (self.builder_id, self.step_seq)
    }
}
impl Node for SleepNode {
    fn id(&self) -> &str {
        &self.id
    }
}
impl sealed::Sealed for JoinNode {}
impl sealed::NodeOps for JoinNode {
    fn node_ref(&self) -> (u64, i32) {
        (self.builder_id, self.step_seq)
    }
}
impl Node for JoinNode {
    fn id(&self) -> &str {
        &self.id
    }
}

/// A join: the rule of `waits_for` and `completes_when`. Made from [`AllOf`], [`AnyOf`] or [`QuorumOf`].
#[derive(Debug)]
pub struct Join {
    data: crate::graph_build::JoinData,
}

impl Join {
    pub(crate) fn into_data(self) -> crate::graph_build::JoinData {
        self.data
    }
}

/// Holds when every member holds. A member is a node that completed (`completed`) or that ended in any way (`ended`).
#[derive(Debug)]
pub struct AllOf {
    data: crate::graph_build::JoinData,
}

/// Holds when one member holds.
#[derive(Debug)]
pub struct AnyOf {
    data: crate::graph_build::JoinData,
}

macro_rules! join_member_builders {
    ($name:ident) => {
        impl $name {
            pub fn completed(mut self, node: &impl Node) -> $name {
                self.data.push_node(node.node_ref(), false);
                self
            }
            pub fn ended(mut self, node: &impl Node) -> $name {
                self.data.push_node(node.node_ref(), true);
                self
            }
            pub fn all_completed<T, E>(mut self, nodes: &[WorkNode<T, E>]) -> $name {
                for node in nodes {
                    self.data.push_node((node.builder_id, node.step_seq), false);
                }
                self
            }
            pub fn all_ended<T, E>(mut self, nodes: &[WorkNode<T, E>]) -> $name {
                for node in nodes {
                    self.data.push_node((node.builder_id, node.step_seq), true);
                }
                self
            }
            /// A nested join as one member.
            pub fn join(mut self, join: impl Into<Join>) -> $name {
                self.data.push_nested(join.into().into_data());
                self
            }
        }
        impl From<$name> for Join {
            fn from(join: $name) -> Join {
                Join { data: join.data }
            }
        }
    };
}

macro_rules! join_members {
    ($name:ident, $rule:expr) => {
        impl $name {
            pub fn new() -> $name {
                $name {
                    data: crate::graph_build::JoinData::new($rule),
                }
            }
        }
        impl Default for $name {
            fn default() -> Self {
                Self::new()
            }
        }
        join_member_builders!($name);
    };
}

join_members!(AllOf, crate::graph_build::JoinRuleData::AllOf);
join_members!(AnyOf, crate::graph_build::JoinRuleData::AnyOf);

/// Holds when at least `min_completed` members hold (for `ended` or nested `join` members, counts members that hold).
#[derive(Debug)]
pub struct QuorumOf {
    data: crate::graph_build::JoinData,
}

impl QuorumOf {
    pub fn new(min_completed: usize) -> QuorumOf {
        QuorumOf {
            data: crate::graph_build::JoinData::new(crate::graph_build::JoinRuleData::QuorumOf(
                min_completed,
            )),
        }
    }
}

join_member_builders!(QuorumOf);

/// A stand-in for the outcomes of `nodes`, in order, only for a field of another node's input.
pub fn outcomes_of<T, E>(nodes: &[WorkNode<T, E>]) -> Vec<NodeOutcome<T, E>> {
    nodes.iter().map(WorkNode::outcome).collect()
}

/// A stand-in for the values of `nodes`, in order (every node must complete), only for a field of another node's input.
pub fn values_of<T, E>(_nodes: &[WorkNode<T, E>]) -> Vec<T> {
    crate::link::defect("graph node value".to_owned(), "a node value placeholder cannot be built in Rust: the owner decides its form at the end-API review".to_owned())
}

/// The end rule of a graph: its output node and its end join.
#[derive(Debug)]
pub struct GraphEnd<T> {
    builder_id: u64,
    output_step_seq: i32,
    value: PhantomData<fn() -> T>,
}

impl<T> GraphEnd<T> {
    pub(crate) fn new(builder_id: u64, output_step_seq: i32) -> GraphEnd<T> {
        GraphEnd {
            builder_id,
            output_step_seq,
            value: PhantomData,
        }
    }

    pub(crate) fn builder_id(&self) -> u64 {
        self.builder_id
    }
}

/// Builds the nodes of one graph run from its input (at most 10,000 nodes; node ids unique, 1 to 255 bytes).
#[derive(Debug)]
pub struct GraphBuilder {
    inner: crate::graph_build::GraphBuilderInner,
}

impl GraphBuilder {
    pub(crate) fn new(
        specs: std::sync::Arc<crate::registry::CallSpecs>,
        origin: Origin,
        root_origin: Origin,
    ) -> GraphBuilder {
        GraphBuilder {
            inner: crate::graph_build::GraphBuilderInner::new(specs, origin, root_origin),
        }
    }

    pub(crate) fn finish<T>(
        &mut self,
        end: &GraphEnd<T>,
    ) -> Result<horsies_core::host::GraphBlueprint, horsies_core::host::GraphBuildUserError> {
        self.inner.finish(end)
    }

    pub fn task<In: Value, T: Value, E: HorsiesError>(
        &mut self,
        node_id: impl Into<String>,
        call: TaskCall<In, T, E>,
    ) -> WorkNode<T, E> {
        self.inner
            .add_task(node_id.into(), &call, None, std::iter::empty())
    }
    /// As `task`, with 1 to 8 end hooks that start when the node ends.
    pub fn task_with_end_hooks<In: Value, T: Value, E: HorsiesError>(
        &mut self,
        node_id: impl Into<String>,
        call: TaskCall<In, T, E>,
        hooks: impl IntoIterator<Item = EndHook<StepEndHookInput<In, T, E>>>,
    ) -> WorkNode<T, E> {
        self.inner.add_task(node_id.into(), &call, None, hooks)
    }
    /// A node that runs when `waits_for` holds; a node whose join can no longer hold ends `NodeSkipped`.
    pub fn task_after<In: Value, T: Value, E: HorsiesError>(
        &mut self,
        node_id: impl Into<String>,
        call: TaskCall<In, T, E>,
        waits_for: impl Into<Join>,
    ) -> WorkNode<T, E> {
        self.inner.add_task(
            node_id.into(),
            &call,
            Some(waits_for.into()),
            std::iter::empty(),
        )
    }
    /// As `task_after`, with 1 to 8 end hooks.
    pub fn task_after_with_end_hooks<In: Value, T: Value, E: HorsiesError>(
        &mut self,
        node_id: impl Into<String>,
        call: TaskCall<In, T, E>,
        waits_for: impl Into<Join>,
        hooks: impl IntoIterator<Item = EndHook<StepEndHookInput<In, T, E>>>,
    ) -> WorkNode<T, E> {
        self.inner
            .add_task(node_id.into(), &call, Some(waits_for.into()), hooks)
    }
    pub fn child<In: Value, T: Value, E: HorsiesError>(
        &mut self,
        node_id: impl Into<String>,
        call: WorkflowCall<In, T, E>,
    ) -> WorkNode<T, ChildError<E>> {
        self.inner
            .add_child(node_id.into(), &call, None, std::iter::empty())
    }
    /// As `child`, with 1 to 8 end hooks (hook error type is `ChildError<E>`).
    pub fn child_with_end_hooks<In: Value, T: Value, E: HorsiesError>(
        &mut self,
        node_id: impl Into<String>,
        call: WorkflowCall<In, T, E>,
        hooks: impl IntoIterator<Item = EndHook<StepEndHookInput<In, T, ChildError<E>>>>,
    ) -> WorkNode<T, ChildError<E>> {
        self.inner.add_child(node_id.into(), &call, None, hooks)
    }
    pub fn child_after<In: Value, T: Value, E: HorsiesError>(
        &mut self,
        node_id: impl Into<String>,
        call: WorkflowCall<In, T, E>,
        waits_for: impl Into<Join>,
    ) -> WorkNode<T, ChildError<E>> {
        self.inner.add_child(
            node_id.into(),
            &call,
            Some(waits_for.into()),
            std::iter::empty(),
        )
    }
    /// As `child_after`, with 1 to 8 end hooks (hook error type is `ChildError<E>`).
    pub fn child_after_with_end_hooks<In: Value, T: Value, E: HorsiesError>(
        &mut self,
        node_id: impl Into<String>,
        call: WorkflowCall<In, T, E>,
        waits_for: impl Into<Join>,
        hooks: impl IntoIterator<Item = EndHook<StepEndHookInput<In, T, ChildError<E>>>>,
    ) -> WorkNode<T, ChildError<E>> {
        self.inner
            .add_child(node_id.into(), &call, Some(waits_for.into()), hooks)
    }
    /// Waits for a signal with no reply (`Signal<P, Infallible>`), or fails `SignalWaitTimedOut` when `until` passes;
    /// downstream `.value()` consumers are `NodeSkipped` on timeout while `.ended()` joins proceed.
    #[allow(
        clippy::needless_pass_by_value,
        reason = "frozen v9 public API signature"
    )]
    pub fn signal_wait<P>(
        &mut self,
        node_id: impl Into<String>,
        arrival: WaitMember<SignalReceived<P, Infallible>>,
        until: impl TimeBound,
    ) -> SignalWaitNode<P> {
        self.inner
            .add_signal_wait(node_id.into(), arrival, &until, None)
    }
    #[allow(
        clippy::needless_pass_by_value,
        reason = "frozen v9 public API signature"
    )]
    pub fn signal_wait_after<P>(
        &mut self,
        node_id: impl Into<String>,
        arrival: WaitMember<SignalReceived<P, Infallible>>,
        until: impl TimeBound,
        waits_for: impl Into<Join>,
    ) -> SignalWaitNode<P> {
        self.inner
            .add_signal_wait(node_id.into(), arrival, &until, Some(waits_for.into()))
    }
    /// Waits until `until` (a `Duration` counts from when this node becomes ready; a timestamp is an absolute UTC instant).
    #[allow(
        clippy::needless_pass_by_value,
        reason = "frozen v9 public API signature"
    )]
    pub fn sleep(&mut self, node_id: impl Into<String>, until: impl TimeBound) -> SleepNode {
        self.inner.add_sleep(node_id.into(), &until, None)
    }
    /// As `sleep`, starting when `waits_for` holds (a `Duration` counts from when `waits_for` holds).
    #[allow(
        clippy::needless_pass_by_value,
        reason = "frozen v9 public API signature"
    )]
    pub fn sleep_after(
        &mut self,
        node_id: impl Into<String>,
        until: impl TimeBound,
        waits_for: impl Into<Join>,
    ) -> SleepNode {
        self.inner
            .add_sleep(node_id.into(), &until, Some(waits_for.into()))
    }
    /// Names a reusable join as a node (runs no work; completes when `join` holds).
    pub fn join(&mut self, node_id: impl Into<String>, join: impl Into<Join>) -> JoinNode {
        self.inner.add_join(node_id.into(), join.into())
    }
    /// The node's value is published under `value` when the node completes.
    pub fn publish_as<T, E>(&mut self, node: &WorkNode<T, E>, value: PublishedValue<T>) {
        self.inner.set_publish_as(node, value);
    }
    /// The run completes with `output`'s value when `completes_when` holds; else it fails `EndJoinNotMet`.
    pub fn end<T, E>(
        &mut self,
        output: &WorkNode<T, E>,
        completes_when: impl Into<Join>,
    ) -> GraphEnd<T> {
        self.inner.set_end(output, completes_when.into())
    }
    /// What created this run.
    pub fn origin(&self) -> &Origin {
        &self.inner.origin
    }
    /// Top-level origin of this run's lineage.
    pub fn root_origin(&self) -> &Origin {
        &self.inner.root_origin
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Run ends and end hook inputs
// ---------------------------------------------------------------------------------------------------------------------

/// How a workflow run ended: a child run's outcome, a run end hook's end, a step read's outcome.
#[derive(Debug, Clone)]
pub enum RunEnd<T, E> {
    Completed(T),
    Failed(E),
    SystemFailure(SystemFailure),
    Cancelled(Cancelled),
    DeadlinePassed(DeadlinePassed),
    EndJoinNotMet(EndJoinNotMet),
    /// The parent run ended and released this child run, which keeps running (a child step only).
    ChildStepReleased {
        child: WorkflowRunId,
        released_at: DateTime<Utc>,
    },
}

/// The input of a run end hook: the run, its input and how it ended.
#[derive(Debug)]
#[non_exhaustive]
pub struct RunEndHookInput<In, T, E> {
    pub run: WorkflowRunRef<In, T, E>,
    pub input: In,
    pub end: RunEnd<T, E>,
}

/// The input of a step end hook: the run, the 1-based step number, the step's input, and how the step ended. For child
/// workflow steps, `E` is [`ChildError`] so `StepError::Failed(ChildError::EndJoinNotMet(..))` covers a child graph whose
/// end join was not met.
#[derive(Debug)]
#[non_exhaustive]
pub struct StepEndHookInput<In, T, E> {
    pub run: WorkflowRunId,
    pub step: u32,
    pub input: In,
    pub end: StepEnd<T, E>,
}

/// How a step ended, as its step end hook sees it.
#[derive(Debug)]
pub enum StepEnd<T, E> {
    /// The step's task run or child run ended.
    Ended(Result<T, StepError<E>>),
    /// The parent run ended and released the step's child run, which keeps running.
    ChildReleased {
        child: WorkflowRunId,
        released_at: DateTime<Utc>,
    },
}

impl<In, T, E> RunEndHookInput<In, T, E> {
    pub fn end_kind(&self) -> RunEndKind {
        match &self.end {
            RunEnd::Completed(_) => RunEndKind::Completed,
            RunEnd::Failed(_) | RunEnd::SystemFailure(_) | RunEnd::EndJoinNotMet(_) => {
                RunEndKind::Failed
            }
            RunEnd::Cancelled(_) => RunEndKind::Cancelled,
            RunEnd::DeadlinePassed(_) => RunEndKind::DeadlinePassed,
            RunEnd::ChildStepReleased { .. } => crate::link::defect(
                "RunEndHookInput::end_kind".to_owned(),
                "a run end hook input never holds a released child step".to_owned(),
            ),
        }
    }
}

impl<In, T, E> StepEndHookInput<In, T, E> {
    pub fn end_kind(&self) -> StepEndKind {
        match &self.end {
            StepEnd::Ended(Ok(_)) => StepEndKind::Completed,
            StepEnd::Ended(Err(StepError::Failed(_) | StepError::SystemFailure(_))) => {
                StepEndKind::Failed
            }
            StepEnd::Ended(Err(StepError::Cancelled(_))) => StepEndKind::Cancelled,
            StepEnd::Ended(Err(StepError::DeadlinePassed(_))) => StepEndKind::DeadlinePassed,
            StepEnd::ChildReleased { .. } => StepEndKind::ChildReleased,
        }
    }
}

impl<In: Serialize, T: Serialize, E: Send + Sync + 'static> Serialize
    for RunEndHookInput<In, T, E>
{
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        crate::error_codec::serialize_run_end_hook_input(self, serializer)
    }
}

impl<
        'de,
        In: serde::de::DeserializeOwned,
        T: serde::de::DeserializeOwned,
        E: Send + Sync + 'static,
    > Deserialize<'de> for RunEndHookInput<In, T, E>
{
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        crate::error_codec::deserialize_run_end_hook_input(deserializer)
    }
}

impl<In: Serialize, T: Serialize, E: Send + Sync + 'static> Serialize
    for StepEndHookInput<In, T, E>
{
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        crate::error_codec::serialize_step_end_hook_input(self, serializer)
    }
}

impl<'de, In: Deserialize<'de>, T: Deserialize<'de>, E: Send + Sync + 'static> Deserialize<'de>
    for StepEndHookInput<In, T, E>
{
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        crate::error_codec::deserialize_step_end_hook_input(deserializer)
    }
}
