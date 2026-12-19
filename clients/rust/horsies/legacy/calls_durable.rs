//! Durable workflow context execution over `horsies_core::host::DurableContextHandle`.
//!
//! Serves both `WorkflowContext` (`SuspendMode::AsyncPending`) and `blocking::WorkflowContext`
//! (`SuspendMode::BlockingUnwind`) through one implementation so async and blocking durable
//! functions share identical journal encoding, suspension handling, and refusal mapping.

use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use horsies_core::catalog::WorkflowRunState as CoreWorkflowRunState;
use horsies_core::definitions::{EndHookDeadline, HookTargetSpec};
use horsies_core::host::{
    ChangeAnswer, ChangeMemberRefusal, ChildAtParentEnd as CoreChildAtParentEnd, CommandAnswer,
    CommandRefusal, ContextAnswer, ContextReply, DatabaseStepCall as CoreDatabaseStepCall,
    DatabaseStepConfig, DurableBodyError, DurableBodyResult, DurableChildRequest,
    DurableContextHandle, DurableHandle, DurableSleepRequest, DurableStepOutcome,
    DurableTaskRequest, EndRequestAnswer, EndRequestRefusal as CoreEndRequestRefusal,
    EndRequested as CoreEndRequested, FailureMessage, GraphTimerTarget,
    InlineStepCall as CoreInlineStepCall, InlineStepConfig, InvalidDurableCall, NewSegmentError,
    ObservedFact, ReceivedSignal, RecordBegun, RecordComputed, RecordedEndRequest, RecordedRead,
    RecordedReadRefusal as CoreRecordedReadRefusal, RecordedReply, RecordedRunRefusal,
    RecordedSend, RecordedSignal, RecordedSignalOrStart, RecordedSignalOrStartRefusal,
    RecordedSignalRefusal, RecordedStart, RecordedTaskRunCancel, RecordedWorkflowCommand,
    SignalRefusal as CoreSignalRefusal, SignalSendAnswer, TaskEndOutcome, WaitAllAnswer,
    WaitAllMemberAnswer, WaitFirstAnswer, WorkflowAbsenceReason,
};
use horsies_core::operations::reads::{
    ChangeSeen, ChangeToken as CoreChangeToken, ReplyNotComingCause as CoreReplyNotComingCause,
};
use horsies_core::operations::wire::context::calls::WireContextCall;
use horsies_core::operations::wire::context::members::{
    CancelScopeWire, EndingTaskPolicyWire, HandleWire, MatchKeyWire, RunLocationWire,
    SentSignalWire, TaskLocationWire, TimerWire,
};
use horsies_core::operations::wire::context::request_members::{
    ChangeOfWire, CommandActionWire, DeadlineScopeWire, DeclaredLimitWire, DedupWire, DueWire,
    KeepWire, OnceWire, ReadTargetWire, ReadWhatWire, RetryWire, RunLimitScopeWire,
    SignalArrivalWire, StartDeadlineWire, TaskDeadlineWire, TaskFactWire, WaitMemberWire,
    WaitUntilWire, WatchedFactWire, WorkflowFactWire,
};
use horsies_core::operations::wire::context::requests::{
    CancelTaskCall, CommandCall, ReadOtherRunCall, RequestEndCall, SendCall,
    SignalCall as WireSignalCall, SignalOrStartCall, StartCall, WaitAllCall, WaitFirstCall,
};
use horsies_core::operations::wire::context::scalars::{
    EngineList, Int32, SignedMicros, Small, StepPriority, TextSlot,
};
use horsies_core::operations::wire::families::sends::values::{
    DeadlineScope as CoreDeadlineScope, RetentionWire, TaskSendDeadline,
};
use horsies_core::operations::wire::scalars::{Decimal, Span};
use horsies_core::text_forms::ChangeTokenText;
use horsies_core::values::{
    creating_run_limit_key_digest, decode_stored_bytes, input_field_limit_key_digest,
    whole_limit_key_digest, CodecContext as CoreCodecContext, CodecRole as CoreCodecRole,
    CodecRoot as CoreCodecRoot, ValueCodec as CoreValueCodec, ValueCodecError,
};
use uuid::Uuid;

use crate::app::{
    RecordedCommandError, RequestEndRefusal, TaskCancelRefusal, UnblockRefusal, ValueReadError,
    VersionMoveRefusal,
};
use crate::context::{
    ChangeOfAfterError, ChangeOfEndError, ChangeOfReplyError, ChildAtParentEnd, EndRequested,
    KeyedRecordedCallError, NewSegment, Pending, RecordedCallError, RecordedReadRefusal,
    RecordedSignalError, RecordedSignalOrStartError, RunEnd, SignalReceived, SignaledOrStarted,
    StepError, TimeReached, WaitMember, WaitMemberDecoder, WaitMemberKind,
};
use crate::definitions::{
    DatabaseStepCall, EndHook, HorsiesError, InlineStepCall, Once, PublishedValue, Retention,
    SignalCall, TaskCall, Value, WorkflowCall,
};
use crate::registry::{Bound, CallSpecs, EndHookTargetData, KeyFn, RunLimitData, ScopeData};
use crate::results::{
    CallName, CancelRefusedTaskRunning, CommandNotAllowedInState, CommandOnOwnRun,
    GraphRunRefusesEndRequest, InvalidCall, InvalidCallCode, KeyConflict, KeyRunEndedInsideWindow,
    KeyRunEndedKeyKeptForever, KeyRunEnding, NameKind, NamedTarget, NewSegmentWithOpenSteps,
    NotQuarantined, QuarantineNotCurrent, RefusalSubject, RefusalTarget, RunAlreadyEnded,
    RunDroppedByRetention, RunId, RunLimitFull, RunNotFound, RunNotFoundMayStillCommit,
    RunOfAnotherDefinition, RunStateCode, SignalAlreadyReplied, SignalBufferFull,
    SignalDedupKeyConflict, SignalRefusedWorkflowRunEnding, TaskRunIsStepOfWorkflowRun,
    TokenOfAnotherRun, ValueErased, VersionMoveChangesRunLimit, VersionMoveDropsBufferedSignal,
    VersionMoveOfGraphRun, WaitTargetRunsInsideWakeUp,
};
use crate::runs::{
    BuiltInCode, CancelScope, Cancelled, ChangeToken, CommandApplied, DeadlinePassed,
    EndJoinNotMet, EndRequestRecorded, FailureCode, Origin, QuarantineId, RefCodec, ReplyNotComing,
    ReplyNotComingCause, RunEndKind, RunningSteps, Seen, Sent, SignalDelivery, SignalSent, Started,
    SystemFailure, TaskRunId, TaskRunRef, VersionMoveRecorded, WorkflowFailureCause, WorkflowRunId,
    WorkflowRunRef,
};

/// How a durable body yields control when the core seals or suspends its context.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SuspendMode {
    /// Async `DurableFunction::run`: stay pending so `CaughtBody` sees `is_sealed_and_idle()`.
    AsyncPending,
    /// Blocking `BlockingDurableFunction::run`: unwind with `DurableSuspendToken`.
    BlockingUnwind,
}

/// Shared state held by `WorkflowContext` (and wrapped by `blocking::WorkflowContext`).
pub struct DurableInner {
    pub(crate) handle: DurableContextHandle,
    pub(crate) specs: Arc<CallSpecs>,
    pub(crate) codec: Arc<dyn CoreValueCodec>,
    pub(crate) origin: Origin,
    pub(crate) root_origin: Origin,
    pub(crate) workflow_name: &'static str,
    pub(crate) suspend_mode: SuspendMode,
    pub(crate) end_run_cancelled:
        Arc<std::sync::Mutex<Option<horsies_core::host::EndRunCancelled>>>,
}

impl std::fmt::Debug for DurableInner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DurableInner")
            .field("workflow_name", &self.workflow_name)
            .field("workflow_run_id", &self.handle.workflow_run_id())
            .field("suspend_mode", &self.suspend_mode)
            .finish()
    }
}

impl DurableInner {
    pub(crate) fn new(
        handle: DurableContextHandle,
        specs: Arc<CallSpecs>,
        codec: Arc<dyn CoreValueCodec>,
        workflow_name: &'static str,
        suspend_mode: SuspendMode,
    ) -> Self {
        let origin = crate::convert::workflow_run_origin_of(&handle.facts().origin);
        let root_origin = crate::convert::workflow_run_origin_of(&handle.facts().root_origin);
        Self {
            handle,
            specs,
            codec,
            origin,
            root_origin,
            workflow_name,
            suspend_mode,
            end_run_cancelled: Arc::new(std::sync::Mutex::new(None)),
        }
    }

    pub(crate) fn record_end_run_cancelled(&self, token: horsies_core::host::EndRunCancelled) {
        let mut slot = self
            .end_run_cancelled
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *slot = Some(token);
    }

    /// Suspends the body according to its execution mode. Never returns.
    pub(crate) async fn suspend_now(&self) -> ! {
        match self.suspend_mode {
            SuspendMode::AsyncPending => {
                std::future::pending::<()>().await;
                unreachable!("pending future never resolves")
            }
            SuspendMode::BlockingUnwind => {
                std::panic::resume_unwind(Box::new(horsies_core::host::DurableSuspendToken))
            }
        }
    }

    /// Dispatches a named wire call, suspending on sealed/ending failures and returning
    /// `Err(InvalidCall)` only when the core answers `DurableBodyError::InvalidCall`.
    pub(crate) async fn dispatch_named(
        &self,
        call: CallName,
        wire: WireContextCall,
    ) -> Result<ContextAnswer, InvalidCall> {
        match self.handle.dispatch_named(wire).await {
            ContextReply::Answer(answer) => Ok(answer),
            ContextReply::Suspended | ContextReply::Stopped => self.suspend_now().await,
            ContextReply::Failed(error) => self.handle_body_error(call, error).await,
            ContextReply::Defect(defect) => {
                crate::link::defect(defect.subject.text(), defect.cause.text())
            }
        }
    }

    /// Maps a `DurableBodyError` from a direct `DurableContextHandle` call: suspends on any
    /// wake-up-ending failure or suspend signal, and converts `InvalidCall` into v9 `InvalidCall`.
    pub(crate) async fn handle_body_error<T>(
        &self,
        call: CallName,
        error: DurableBodyError,
    ) -> Result<T, InvalidCall> {
        match error {
            DurableBodyError::InvalidCall(invalid) => Err(invalid_from_durable(call, &invalid)),
            DurableBodyError::Suspend(_)
            | DurableBodyError::WakeUpTimeLimit { .. }
            | DurableBodyError::LostClaim
            | DurableBodyError::RunAbsent
            | DurableBodyError::CallDeferred { .. }
            | DurableBodyError::Quarantine(_)
            | DurableBodyError::VersionMoveRefused(_)
            | DurableBodyError::VersionMoveSuperseded
            | DurableBodyError::Broker(_)
            | DurableBodyError::DatabaseFailureOfCall { .. }
            | DurableBodyError::WorkflowFailed { .. } => self.suspend_now().await,
            DurableBodyError::NewSegment(err) => crate::link::defect(
                format!("{call:?}"),
                format!("unexpected new_segment error on non-segment call: {err}"),
            ),
        }
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Subject & InvalidCall helpers
// ---------------------------------------------------------------------------------------------------------------------

fn subject_none(call: CallName) -> RefusalSubject {
    RefusalSubject { call, target: None }
}

fn subject_wf(call: CallName, id: Uuid) -> RefusalSubject {
    RefusalSubject {
        call,
        target: Some(RefusalTarget::Run(RunId::Workflow(WorkflowRunId::of_core(
            horsies_core::refusal::WorkflowRunId::new(id),
        )))),
    }
}

fn subject_task(call: CallName, id: Uuid) -> RefusalSubject {
    RefusalSubject {
        call,
        target: Some(RefusalTarget::Run(RunId::Task(TaskRunId::of_core(
            horsies_core::refusal::TaskRunId::new(id),
        )))),
    }
}

fn subject_named(call: CallName, kind: NameKind, name: &str) -> RefusalSubject {
    RefusalSubject {
        call,
        target: Some(RefusalTarget::Named(NamedTarget {
            kind,
            name: name.to_owned(),
        })),
    }
}

fn invalid_from_durable(call: CallName, invalid: &InvalidDurableCall) -> InvalidCall {
    let detail = invalid.to_string();
    let (code, field) = match invalid {
        InvalidDurableCall::WireValueRefused { code, field, .. } => (
            crate::mirror::invalid_call_code_of_core(*code),
            format!("{field:?}"),
        ),
        InvalidDurableCall::PublishedValueTooLarge { .. } => {
            (InvalidCallCode::ValueTooLarge, "current".to_owned())
        }
        InvalidDurableCall::PublishedValueNotDeclared { .. } => (
            InvalidCallCode::PublishedValueNotDeclared,
            "value".to_owned(),
        ),
        InvalidDurableCall::RunLimitKeyMissingAtRun { .. } => {
            (InvalidCallCode::InputRefused, "input".to_owned())
        }
        _ => (InvalidCallCode::InputRefused, "call".to_owned()),
    };
    InvalidCall {
        code,
        field,
        subject: subject_none(call),
        detail,
    }
}

fn defect_on_invalid(call: CallName, invalid: InvalidCall) -> ! {
    crate::link::defect(format!("{call:?}"), invalid.detail)
}

fn unexpected_answer(call: CallName, answer: &ContextAnswer) -> ! {
    crate::link::defect(
        format!("{call:?}"),
        format!("core returned unexpected answer variant {answer:?}"),
    )
}

// ---------------------------------------------------------------------------------------------------------------------
// Decoding step outcomes and stored values
// ---------------------------------------------------------------------------------------------------------------------

fn built_in_code_from_str(code: &str) -> Option<BuiltInCode> {
    match code {
        "UNHANDLED_EXCEPTION" => Some(BuiltInCode::UnhandledException),
        "RETURN_TYPE_MISMATCH" => Some(BuiltInCode::ReturnTypeMismatch),
        "RETURN_NOT_A_TASK_RESULT" => Some(BuiltInCode::ReturnNotATaskResult),
        "STORED_INPUT_UNREADABLE" => Some(BuiltInCode::StoredInputUnreadable),
        "RESULT_TOO_LARGE" => Some(BuiltInCode::ResultTooLarge),
        "TASK_TIMEOUT" => Some(BuiltInCode::TaskTimeout),
        "TASK_STUCK" => Some(BuiltInCode::TaskStuck),
        "INLINE_STEP_STOPPED_BY_WAKE_UP_TIME_LIMIT" => {
            Some(BuiltInCode::InlineStepStoppedByWakeUpTimeLimit)
        }
        "ATTEMPT_CRASHED_ITS_CHILD_PROCESS" => Some(BuiltInCode::AttemptCrashedItsChildProcess),
        "ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS" => {
            Some(BuiltInCode::AttemptLostWithSharedChildProcess)
        }
        "ATTEMPT_LOST_WHEN_REUSED_CHILD_PROCESS_DIED" => {
            Some(BuiltInCode::AttemptLostWhenReusedChildProcessDied)
        }
        "ATTEMPT_LOST_WITH_WORKER" => Some(BuiltInCode::AttemptLostWithWorker),
        "ATTEMPT_LOST_AT_WORKER_SHUTDOWN" => Some(BuiltInCode::AttemptLostAtWorkerShutdown),
        "ATTEMPT_LOST_SEAT_LEASE_EXPIRED" => Some(BuiltInCode::AttemptLostSeatLeaseExpired),
        "ATTEMPT_LOST_SEAT_DEFECT" => Some(BuiltInCode::AttemptLostSeatDefect),
        "NEIGHBOUR_BLOCKED_LOOP" => Some(BuiltInCode::NeighbourBlockedLoop),
        "NEIGHBOUR_STUCK" => Some(BuiltInCode::NeighbourStuck),
        "TASK_BLOCKED_EVENT_LOOP" => Some(BuiltInCode::TaskBlockedEventLoop),
        "DEADLINE_PASSED_BEFORE_ATTEMPT" => Some(BuiltInCode::DeadlinePassedBeforeAttempt),
        "DEADLINE_PASSED_WAITING_FOR_LIMIT_PLACE" => {
            Some(BuiltInCode::DeadlinePassedWaitingForLimitPlace)
        }
        "DEADLINE_PASSED_WHILE_QUEUE_PAUSED" => Some(BuiltInCode::DeadlinePassedWhileQueuePaused),
        "STEP_INPUT_REFUSED" => Some(BuiltInCode::StepInputRefused),
        "RUN_LIMIT_FULL" => Some(BuiltInCode::RunLimitFull),
        "CHILD_DEPTH_LIMIT_REACHED" => Some(BuiltInCode::ChildDepthLimitReached),
        "SIGNAL_WAIT_TIMED_OUT" => Some(BuiltInCode::SignalWaitTimedOut),
        "UNHANDLED_FAILED_OUTCOME" => Some(BuiltInCode::UnhandledFailedOutcome),
        "FAILED_OUTCOME_RETURNED" => Some(BuiltInCode::FailedOutcomeReturned),
        "UNHANDLED_MAYBE_OUTCOME" => Some(BuiltInCode::UnhandledMaybeOutcome),
        _ => None,
    }
}

fn workflow_failure_from_str(code: &str) -> Option<WorkflowFailureCause> {
    match code {
        "FAILED_BY_OPERATOR" => Some(WorkflowFailureCause::FailedByOperator),
        "FAILED_BY_RUN" => Some(WorkflowFailureCause::FailedByRun),
        "END_JOIN_NOT_MET" => Some(WorkflowFailureCause::EndJoinNotMet),
        _ => None,
    }
}

/// The `ended_at` of a durable end. A durable end without one is a defect of the core's answer.
fn ended_at_of_durable_end(subject: &str, ended_at: Option<DateTime<Utc>>) -> DateTime<Utc> {
    match ended_at {
        Some(ended_at) => ended_at,
        None => crate::link::defect(
            subject.to_owned(),
            "the core answered a durable end with no ended_at".to_owned(),
        ),
    }
}

/// How a cancelled or expired durable end reads: a cancel with its cause, or a deadline that passed with its cause.
enum CancelledEnd {
    Cancelled(Cancelled),
    DeadlinePassed(DeadlinePassed),
}

/// The end of a durable run or step that the core marked cancelled. A deadline cause makes it a deadline that passed;
/// otherwise the cancel cause says why. An end with neither cause is a defect of the core's answer.
fn cancelled_end_of(
    subject: &str,
    ended_at: Option<DateTime<Utc>>,
    cancel_cause: Option<horsies_core::catalog::CancelCause>,
    deadline_cause: Option<horsies_core::catalog::DeadlineCause>,
) -> CancelledEnd {
    let ended_at = ended_at_of_durable_end(subject, ended_at);
    match (deadline_cause, cancel_cause) {
        (Some(cause), _) => CancelledEnd::DeadlinePassed(DeadlinePassed {
            cause: crate::mirror::deadline_cause_of_core(cause),
            ended_at,
        }),
        (None, Some(cause)) => CancelledEnd::Cancelled(Cancelled {
            cause: crate::mirror::cancel_cause_of_core(cause),
            ended_at,
        }),
        (None, None) => crate::link::defect(
            subject.to_owned(),
            "the core answered a cancelled end with no cancel cause and no deadline cause"
                .to_owned(),
        ),
    }
}

/// The public `detail` of a system failure is text: a message that the run did not give is the empty text there.
fn failure_message_text(message: FailureMessage) -> String {
    match message {
        FailureMessage::Given(text) => text,
        FailureMessage::NotGiven => String::new(),
    }
}

fn decode_failure_code(code: &str) -> FailureCode {
    if let Some(built_in) = built_in_code_from_str(code) {
        return FailureCode::BuiltIn(built_in);
    }
    if let Some(wf) = workflow_failure_from_str(code) {
        return FailureCode::Workflow(wf);
    }
    FailureCode::BuiltIn(BuiltInCode::UnhandledException)
}

/// Decodes a task step's `DurableStepOutcome` into `Result<T, StepError<E>>`.
pub(crate) fn decode_task_step_outcome<T: Value, E: HorsiesError>(
    outcome: DurableStepOutcome,
) -> Result<T, StepError<E>> {
    match outcome {
        DurableStepOutcome::Succeeded(bytes) => match serde_json::from_slice::<T>(&bytes) {
            Ok(value) => Ok(value),
            Err(cause) => crate::link::defect(
                "step outcome".to_owned(),
                format!("step output did not decode as expected type: {cause}"),
            ),
        },
        DurableStepOutcome::Failed {
            error_code,
            error_message,
            error_data,
            ended_at,
            deadline_cause,
        } => {
            if E::CODES.contains(&error_code.as_str()) {
                let data = error_data.unwrap_or_default();
                let decoded = match serde_json::from_slice::<E>(&data) {
                    Ok(err) => err,
                    Err(cause) => crate::link::defect(
                        "step outcome".to_owned(),
                        format!("declared error `{error_code}` did not decode: {cause}"),
                    ),
                };
                return Err(StepError::Failed(decoded));
            }
            if let Some(cause) = deadline_cause {
                return Err(StepError::DeadlinePassed(DeadlinePassed {
                    cause: crate::mirror::deadline_cause_of_core(cause),
                    ended_at: ended_at_of_durable_end("step outcome", ended_at),
                }));
            }
            if let Some(cause) = crate::error_codec::cancel_cause_from_str(&error_code) {
                return Err(StepError::Cancelled(Cancelled {
                    cause,
                    ended_at: ended_at_of_durable_end("step outcome", ended_at),
                }));
            }
            Err(StepError::SystemFailure(SystemFailure {
                code: decode_failure_code(&error_code),
                detail: error_message.unwrap_or(error_code),
                ended_at: ended_at_of_durable_end("step outcome", ended_at),
            }))
        }
        DurableStepOutcome::Cancelled {
            ended_at,
            cancel_cause,
            deadline_cause,
        } => match cancelled_end_of("step outcome", ended_at, cancel_cause, deadline_cause) {
            CancelledEnd::Cancelled(cancelled) => Err(StepError::Cancelled(cancelled)),
            CancelledEnd::DeadlinePassed(passed) => Err(StepError::DeadlinePassed(passed)),
        },
        DurableStepOutcome::Released { .. } => crate::link::defect(
            "step outcome".to_owned(),
            "task step ended as Released".to_owned(),
        ),
    }
}

#[derive(serde::Deserialize)]
struct EndJoinNotMetWire {
    not_completed_node_ids: Vec<String>,
    total_not_completed: usize,
}

/// Decodes a child workflow step's `DurableStepOutcome` into `RunEnd<T, E>`.
pub(crate) fn decode_child_step_outcome<T: Value, E: HorsiesError>(
    outcome: DurableStepOutcome,
) -> RunEnd<T, E> {
    match outcome {
        DurableStepOutcome::Succeeded(bytes) => match serde_json::from_slice::<T>(&bytes) {
            Ok(value) => RunEnd::Completed(value),
            Err(cause) => crate::link::defect(
                "child outcome".to_owned(),
                format!("child workflow output did not decode as expected type: {cause}"),
            ),
        },
        DurableStepOutcome::Failed {
            error_code,
            error_message,
            error_data,
            ended_at,
            deadline_cause,
        } => {
            if error_code == "END_JOIN_NOT_MET" {
                let (not_completed, total) = error_data
                    .as_deref()
                    .and_then(|bytes| serde_json::from_slice::<EndJoinNotMetWire>(bytes).ok())
                    .map_or((Vec::new(), 0), |detail| {
                        (
                            detail.not_completed_node_ids,
                            crate::link::narrowed::<_, u32>(
                                "calls_durable.rs",
                                detail.total_not_completed,
                            ),
                        )
                    });
                return RunEnd::EndJoinNotMet(EndJoinNotMet {
                    not_completed,
                    total,
                    ended_at: ended_at_of_durable_end("child outcome", ended_at),
                });
            }
            if E::CODES.contains(&error_code.as_str()) {
                let data = error_data.unwrap_or_default();
                let decoded = match serde_json::from_slice::<E>(&data) {
                    Ok(err) => err,
                    Err(cause) => crate::link::defect(
                        "child outcome".to_owned(),
                        format!("child declared error `{error_code}` did not decode: {cause}"),
                    ),
                };
                return RunEnd::Failed(decoded);
            }
            if let Some(cause) = deadline_cause {
                return RunEnd::DeadlinePassed(DeadlinePassed {
                    cause: crate::mirror::deadline_cause_of_core(cause),
                    ended_at: ended_at_of_durable_end("child outcome", ended_at),
                });
            }
            if let Some(cause) = crate::error_codec::cancel_cause_from_str(&error_code) {
                return RunEnd::Cancelled(Cancelled {
                    cause,
                    ended_at: ended_at_of_durable_end("child outcome", ended_at),
                });
            }
            RunEnd::SystemFailure(SystemFailure {
                code: decode_failure_code(&error_code),
                detail: error_message.unwrap_or(error_code),
                ended_at: ended_at_of_durable_end("child outcome", ended_at),
            })
        }
        DurableStepOutcome::Cancelled {
            ended_at,
            cancel_cause,
            deadline_cause,
        } => match cancelled_end_of("child outcome", ended_at, cancel_cause, deadline_cause) {
            CancelledEnd::Cancelled(cancelled) => RunEnd::Cancelled(cancelled),
            CancelledEnd::DeadlinePassed(passed) => RunEnd::DeadlinePassed(passed),
        },
        DurableStepOutcome::Released { child, released_at } => RunEnd::ChildStepReleased {
            child: WorkflowRunId::of_core(horsies_core::refusal::WorkflowRunId::new(child)),
            released_at,
        },
    }
}

fn decode_stored_bytes_plain(
    codec: &dyn CoreValueCodec,
    stored: &[u8],
    context: &CoreCodecContext,
    call: CallName,
) -> Result<Vec<u8>, ValueErased> {
    match decode_stored_bytes(Some(codec), stored, context) {
        Ok(plain) => Ok(plain),
        Err(ValueCodecError::Erased(_)) => Err(ValueErased {
            subject: subject_none(call),
            detail: "stored value was erased".to_owned(),
        }),
        Err(other) => crate::link::defect(
            format!("{call:?}"),
            format!("stored value codec failed to decode: {other}"),
        ),
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Wire builders
// ---------------------------------------------------------------------------------------------------------------------

fn end_hooks_of<I>(
    call: CallName,
    hooks: impl IntoIterator<Item = EndHook<I>>,
) -> Result<Vec<HookTargetSpec>, InvalidCall> {
    let mut specs = Vec::new();
    for hook in hooks {
        match hook.into_data() {
            EndHookTargetData::Task { name, deadline } => specs.push(HookTargetSpec::Task {
                task_name: name.to_owned(),
                deadline: match deadline {
                    Some(length) => EndHookDeadline::AfterEnd(length),
                    None => EndHookDeadline::NoDeadline,
                },
            }),
            EndHookTargetData::Workflow { name, version } => {
                let version_i16 = i16::try_from(version).map_err(|_| {
                    crate::wire::invalid_call(
                        call,
                        InvalidCallCode::CountOutOfRange,
                        "end_hooks",
                        format!("hook workflow version {version} is outside 1..=32,767"),
                    )
                })?;
                specs.push(HookTargetSpec::WorkflowVersion {
                    workflow_name: name.to_owned(),
                    version: version_i16,
                });
            }
        }
    }
    Ok(specs)
}

fn bound_to_timer(
    call: CallName,
    field: &str,
    bound: Bound,
) -> Result<GraphTimerTarget, InvalidCall> {
    match crate::wire::wire_bound(call, field, bound)? {
        Bound::After(duration) => Ok(GraphTimerTarget::AfterDuration {
            duration_micros: crate::link::narrowed::<u128, i64>(field, duration.as_micros()),
        }),
        Bound::At(instant) => Ok(GraphTimerTarget::Until(instant)),
    }
}

fn timer_to_wire(target: GraphTimerTarget) -> TimerWire {
    match target {
        GraphTimerTarget::AfterDuration { duration_micros } => TimerWire::AfterDuration {
            duration_micros: SignedMicros(duration_micros),
        },
        GraphTimerTarget::Until(instant) => TimerWire::Until { instant },
    }
}

fn duration_micros(
    call: CallName,
    field: &str,
    duration: Duration,
) -> Result<Span<{ horsies_core::operations::wire::shape::JSON_INTEGER_MAXIMUM }>, InvalidCall> {
    crate::wire::wire_span(call, field, duration)
}

fn decimal_wire<const MIN: i64, const MAX: i64>(
    call: CallName,
    field: &str,
    value: i64,
) -> Result<Decimal<MIN, MAX>, InvalidCall> {
    Decimal::new(value).map_err(|refused| {
        crate::wire::invalid_call(
            call,
            crate::mirror::invalid_call_code_of_core(refused.invalid_call()),
            field,
            refused.to_string(),
        )
    })
}

pub(crate) fn task_deadline_of(deadline: &crate::definitions::Deadline) -> TaskSendDeadline {
    let scope = match deadline.covers_every_attempt() {
        true => CoreDeadlineScope::BeforeEveryAttempt,
        false => CoreDeadlineScope::BeforeFirstAttempt,
    };
    match deadline.start_by() {
        Bound::After(duration) => TaskSendDeadline::AfterDue { duration, scope },
        Bound::At(instant) => TaskSendDeadline::At { instant, scope },
    }
}

fn task_deadline_wire_of(
    call: CallName,
    deadline: &crate::definitions::Deadline,
) -> Result<TaskDeadlineWire, InvalidCall> {
    let scope = match deadline.covers_every_attempt() {
        true => DeadlineScopeWire::BeforeEveryAttempt,
        false => DeadlineScopeWire::BeforeFirstAttempt,
    };
    match deadline.start_by() {
        Bound::After(duration) => Ok(TaskDeadlineWire::AfterDue {
            duration: duration_micros(call, "deadline", duration)?,
            scope,
        }),
        Bound::At(instant) => Ok(TaskDeadlineWire::At {
            instant: crate::wire::wire_instant(call, "deadline", instant)?,
            scope,
        }),
    }
}

fn due_wire_of(call: CallName, delay: Option<Bound>) -> Result<DueWire, InvalidCall> {
    match delay {
        None => Ok(DueWire::Immediate {}),
        Some(Bound::At(instant)) => Ok(DueWire::At {
            instant: crate::wire::wire_instant(call, "delay", instant)?,
        }),
        Some(Bound::After(delay)) => Ok(DueWire::AfterDelay {
            delay: duration_micros(call, "delay", delay)?,
        }),
    }
}

fn once_wire_of(call: CallName, key: &Once) -> Result<OnceWire, InvalidCall> {
    let keep = match key.keep() {
        None => KeepWire::Forever {},
        Some(duration) => {
            let span = crate::wire::wire_span(call, "key", duration)?;
            let micros = crate::link::narrowed::<u128, i64>("key", span.get().as_micros());
            KeepWire::AfterEnd {
                micros: decimal_wire(call, "key", micros)?,
            }
        }
    };
    Ok(OnceWire {
        key: crate::wire::text(call, "key", key.key())?,
        keep,
    })
}

fn limit_key_text_of<In: 'static>(
    call: CallName,
    limit: Option<&RunLimitData>,
    input: &In,
) -> Result<Option<String>, InvalidCall> {
    let Some(limit) = limit else {
        return Ok(None);
    };
    match &limit.scope {
        ScopeData::WholeLimit | ScopeData::CreatingRun => Ok(None),
        ScopeData::InputField { key, .. } => match key {
            KeyFn::Text(extractor) => {
                let text = extractor(input).ok_or_else(|| {
                    crate::wire::invalid_call(
                        call,
                        InvalidCallCode::InputRefused,
                        "input",
                        format!(
                            "run limit `{}` key extractor did not match input",
                            limit.name
                        ),
                    )
                })?;
                Ok(Some(text))
            }
            KeyFn::Int(extractor) => {
                let number = extractor(input).ok_or_else(|| {
                    crate::wire::invalid_call(
                        call,
                        InvalidCallCode::InputRefused,
                        "input",
                        format!(
                            "run limit `{}` key extractor did not match input",
                            limit.name
                        ),
                    )
                })?;
                Ok(Some(number.to_string()))
            }
        },
    }
}

fn declared_limit_wire_of<In: 'static>(
    call: CallName,
    limit: Option<&RunLimitData>,
    input: &In,
    creating_run_id: Uuid,
) -> Result<Option<DeclaredLimitWire>, InvalidCall> {
    let Some(limit) = limit else {
        return Ok(None);
    };
    let (scope, digest) = match &limit.scope {
        ScopeData::WholeLimit => (
            RunLimitScopeWire::WholeLimit,
            whole_limit_key_digest(limit.name),
        ),
        ScopeData::CreatingRun => (
            RunLimitScopeWire::CreatingRun,
            creating_run_limit_key_digest(creating_run_id),
        ),
        ScopeData::InputField { field, key } => {
            let plain_canonical = match key {
                KeyFn::Text(extractor) => {
                    let value = extractor(input).ok_or_else(|| {
                        crate::wire::invalid_call(
                            call,
                            InvalidCallCode::InputRefused,
                            "input",
                            format!(
                                "run limit `{}` key extractor did not match input",
                                limit.name
                            ),
                        )
                    })?;
                    serde_json::to_vec(&value).map_err(|err| {
                        crate::wire::invalid_call(
                            call,
                            InvalidCallCode::InputRefused,
                            "input",
                            err.to_string(),
                        )
                    })?
                }
                KeyFn::Int(extractor) => {
                    let value = extractor(input).ok_or_else(|| {
                        crate::wire::invalid_call(
                            call,
                            InvalidCallCode::InputRefused,
                            "input",
                            format!(
                                "run limit `{}` key extractor did not match input",
                                limit.name
                            ),
                        )
                    })?;
                    value.to_string().into_bytes()
                }
            };
            (
                RunLimitScopeWire::InputField,
                input_field_limit_key_digest(limit.name, field, &plain_canonical),
            )
        }
    };
    Ok(Some(DeclaredLimitWire {
        limit_name: crate::wire::text(call, "limit", limit.name)?,
        scope,
        limit_key_digest: digest,
    }))
}

fn run_location_wire(
    call: CallName,
    specs: &CallSpecs,
    id: Uuid,
    workflow_name: &str,
    workflow_version: u16,
) -> Result<RunLocationWire, InvalidCall> {
    let retention = specs.workflow_retention(workflow_name, workflow_version);
    Ok(RunLocationWire {
        workflow_run_id: id,
        retention: crate::wire::retention_wire(call, retention)?,
    })
}

fn task_location_wire(
    call: CallName,
    specs: &CallSpecs,
    id: Uuid,
    task_name: &str,
) -> Result<TaskLocationWire, InvalidCall> {
    let retention = specs.task_retention(task_name);
    Ok(TaskLocationWire {
        task_run_id: id,
        retention: crate::wire::retention_wire(call, retention)?,
    })
}

fn match_key_wire(call: CallName, key: Option<String>) -> Result<MatchKeyWire, InvalidCall> {
    match key {
        Some(key) => Ok(MatchKeyWire::Key {
            key: crate::wire::text(call, "match_key", &key)?,
        }),
        None => Ok(MatchKeyWire::NoKey {}),
    }
}

fn dedup_wire(call: CallName, key: Option<String>) -> Result<DedupWire, InvalidCall> {
    match key {
        Some(key) => Ok(DedupWire::ByKey {
            key: crate::wire::text(call, "dedup_key", &key)?,
        }),
        None => Ok(DedupWire::ByRequestId {}),
    }
}

fn run_end_kind_of_core_wf_state(state: CoreWorkflowRunState) -> RunEndKind {
    match state {
        CoreWorkflowRunState::Completed => RunEndKind::Completed,
        CoreWorkflowRunState::Failed => RunEndKind::Failed,
        CoreWorkflowRunState::Cancelled => RunEndKind::Cancelled,
        CoreWorkflowRunState::Expired => RunEndKind::DeadlinePassed,
        other => crate::link::defect(
            "recorded command".to_owned(),
            format!("non-ended workflow state {other:?} in RunAlreadyEnded"),
        ),
    }
}

fn wf_state_code_of(state: CoreWorkflowRunState) -> crate::runs::WorkflowRunStateCode {
    use crate::runs::WorkflowRunStateCode as V9;
    match state {
        CoreWorkflowRunState::Active => V9::Active,
        CoreWorkflowRunState::Paused => V9::Paused,
        CoreWorkflowRunState::Quarantined => V9::Quarantined,
        CoreWorkflowRunState::Ending => V9::Ending,
        CoreWorkflowRunState::QuarantinedWhileEnding => V9::QuarantinedWhileEnding,
        CoreWorkflowRunState::QuarantinedWhilePaused => V9::QuarantinedWhilePaused,
        CoreWorkflowRunState::Completed
        | CoreWorkflowRunState::Failed
        | CoreWorkflowRunState::Cancelled
        | CoreWorkflowRunState::Expired => V9::Ended,
    }
}

fn absence_to_recorded_read(
    call: CallName,
    id: Uuid,
    reason: WorkflowAbsenceReason,
) -> RecordedReadRefusal {
    let subject = subject_wf(call, id);
    match reason {
        WorkflowAbsenceReason::RunNotFound => RecordedReadRefusal::RunNotFound(RunNotFound {
            subject,
            detail: format!("workflow run {id} not found"),
        }),
        WorkflowAbsenceReason::RunDroppedByRetention => {
            RecordedReadRefusal::RunDroppedByRetention(RunDroppedByRetention {
                subject,
                detail: format!("workflow run {id} was dropped by retention"),
            })
        }
        WorkflowAbsenceReason::RunNotFoundMayStillCommit => {
            RecordedReadRefusal::RunNotFoundMayStillCommit(RunNotFoundMayStillCommit {
                subject,
                detail: format!("workflow run {id} not found yet and may still commit"),
            })
        }
    }
}

fn read_refusal_of_core(
    call: CallName,
    kind: NameKind,
    subject: RefusalSubject,
    refusal: CoreRecordedReadRefusal,
) -> RecordedReadRefusal {
    match refusal {
        CoreRecordedReadRefusal::RunNotFound => RecordedReadRefusal::RunNotFound(RunNotFound {
            subject,
            detail: "run not found".to_owned(),
        }),
        CoreRecordedReadRefusal::RunNotFoundMayStillCommit => {
            RecordedReadRefusal::RunNotFoundMayStillCommit(RunNotFoundMayStillCommit {
                subject,
                detail: "run not found yet and may still commit".to_owned(),
            })
        }
        CoreRecordedReadRefusal::RunDroppedByRetention => {
            RecordedReadRefusal::RunDroppedByRetention(RunDroppedByRetention {
                subject,
                detail: "run was dropped by retention".to_owned(),
            })
        }
        CoreRecordedReadRefusal::RunOfAnotherDefinition { found } => {
            RecordedReadRefusal::RunOfAnotherDefinition(RunOfAnotherDefinition {
                found: NamedTarget {
                    kind,
                    name: found.as_str().to_owned(),
                },
                subject,
                detail: format!("{call:?}: target run belongs to another definition"),
            })
        }
    }
}

fn change_member_refusal_of(
    call: CallName,
    subject: RefusalSubject,
    refusal: ChangeMemberRefusal,
) -> ChangeOfEndError {
    match refusal {
        ChangeMemberRefusal::RunNotFound => {
            ChangeOfEndError::Refused(RecordedReadRefusal::RunNotFound(RunNotFound {
                subject,
                detail: "target run not found".to_owned(),
            }))
        }
        ChangeMemberRefusal::RunNotFoundMayStillCommit => ChangeOfEndError::Refused(
            RecordedReadRefusal::RunNotFoundMayStillCommit(RunNotFoundMayStillCommit {
                subject,
                detail: "target run not found yet and may still commit".to_owned(),
            }),
        ),
        ChangeMemberRefusal::RunDroppedByRetention => ChangeOfEndError::Refused(
            RecordedReadRefusal::RunDroppedByRetention(RunDroppedByRetention {
                subject,
                detail: "target run was dropped by retention".to_owned(),
            }),
        ),
        ChangeMemberRefusal::WaitTargetRunsInsideWakeUp => {
            ChangeOfEndError::WaitTargetRunsInsideWakeUp(WaitTargetRunsInsideWakeUp {
                subject,
                detail: format!("{call:?}: target task run runs inside a wake-up"),
            })
        }
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Steps and children
// ---------------------------------------------------------------------------------------------------------------------

pub(crate) async fn run_step<In: Value, T: Value, E: HorsiesError>(
    inner: &DurableInner,
    call: TaskCall<In, T, E>,
    hooks: impl IntoIterator<Item = EndHook<crate::context::StepEndHookInput<In, T, E>>>,
) -> Result<T, StepError<E>> {
    let request = match build_task_step_request(inner, &call, hooks) {
        Ok(request) => request,
        Err(invalid) => defect_on_invalid(CallName::Send, invalid),
    };
    let outcome = match inner.handle.run_step(request).await {
        Ok(outcome) => outcome,
        Err(err) => match inner.handle_body_error(CallName::Send, err).await {
            Ok(outcome) => outcome,
            Err(invalid) => defect_on_invalid(CallName::Send, invalid),
        },
    };
    decode_task_step_outcome::<T, E>(outcome)
}

pub(crate) async fn start_step<In: Value, T: Value, E: HorsiesError>(
    inner: &DurableInner,
    call: TaskCall<In, T, E>,
    hooks: impl IntoIterator<Item = EndHook<crate::context::StepEndHookInput<In, T, E>>>,
) -> Pending<Result<T, StepError<E>>> {
    let request = match build_task_step_request(inner, &call, hooks) {
        Ok(request) => request,
        Err(invalid) => defect_on_invalid(CallName::Send, invalid),
    };
    let handle = match inner.handle.start_step(request).await {
        Ok(handle) => handle,
        Err(err) => match inner.handle_body_error(CallName::Send, err).await {
            Ok(handle) => handle,
            Err(invalid) => defect_on_invalid(CallName::Send, invalid),
        },
    };
    Pending::of_core(handle, decode_task_step_outcome::<T, E>)
}

fn build_task_step_request<In: Value, T: Value, E: HorsiesError>(
    inner: &DurableInner,
    call: &TaskCall<In, T, E>,
    hooks: impl IntoIterator<Item = EndHook<crate::context::StepEndHookInput<In, T, E>>>,
) -> Result<DurableTaskRequest, InvalidCall> {
    let name = CallName::Send;
    let options = call.options();
    if options.delay.is_some() || options.queue.is_some() || options.retention.is_some() {
        return Err(crate::wire::invalid_call(
            name,
            InvalidCallCode::InputRefused,
            "call",
            "delay, queue, and retention overrides are refused on workflow steps".to_owned(),
        ));
    }
    let plain_input = call.encoded_input().clone().map_err(|cause| {
        crate::wire::invalid_call(name, InvalidCallCode::InputRefused, "input", cause)
    })?;
    let spec = inner.specs.task(call.task_name());
    let max_attempts = spec
        .map(|s| crate::link::narrowed::<_, i16>("calls_durable.rs", s.max_attempts))
        .unwrap_or(1);
    let limit_key_text =
        limit_key_text_of(name, spec.and_then(|s| s.run_limit.as_ref()), call.input())?;
    let end_hooks = end_hooks_of(name, hooks)?;
    Ok(DurableTaskRequest {
        task_name: call.task_name().to_owned(),
        plain_input,
        queue_override: None,
        priority_override: options.priority.map(i16::from),
        max_attempts,
        limit_key_text,
        end_hooks,
        deadline: options
            .deadline
            .as_ref()
            .map(|deadline| crate::wire::task_send_deadline_of(name, deadline))
            .transpose()?,
    })
}

pub(crate) async fn run_inline_step<In: Value, T: Value, E: HorsiesError>(
    inner: &DurableInner,
    call: InlineStepCall<In, T, E>,
    hooks: impl IntoIterator<Item = EndHook<crate::context::StepEndHookInput<In, T, E>>>,
) -> Result<T, StepError<E>> {
    let name = CallName::Send;
    let plain_input = match call.encoded_input() {
        Ok(bytes) => bytes.clone(),
        Err(cause) => defect_on_invalid(
            name,
            crate::wire::invalid_call(name, InvalidCallCode::InputRefused, "input", cause.clone()),
        ),
    };
    let end_hooks = match end_hooks_of(name, hooks) {
        Ok(hooks) => hooks,
        Err(invalid) => defect_on_invalid(name, invalid),
    };
    let spec = inner.specs.task(call.task_name());
    let retry = match spec.and_then(|s| s.stored_options.as_ref()) {
        Some(options) => match TextSlot::new(options.clone()) {
            Ok(slot) => RetryWire::ByTaskOptions { options: slot }.into(),
            Err(_) => RetryWire::NoRetry {}.into(),
        },
        None => RetryWire::NoRetry {}.into(),
    };
    let config = InlineStepConfig {
        retry,
        attempt_timeout: spec.map(|s| s.timeout),
        stored_value_limit: inner.specs.stored_value_limit,
    };
    let step = CoreInlineStepCall {
        task_name: call.task_name().to_owned(),
        plain_input,
        config,
        end_hooks,
    };
    let outcome = match inner.handle.run_inline_step(step).await {
        Ok(outcome) => outcome,
        Err(err) => match inner.handle_body_error(name, err).await {
            Ok(outcome) => outcome,
            Err(invalid) => defect_on_invalid(name, invalid),
        },
    };
    decode_task_step_outcome::<T, E>(outcome)
}

pub(crate) async fn run_database_step<In: Value, T: Value, E: HorsiesError>(
    inner: &DurableInner,
    call: DatabaseStepCall<In, T, E>,
    hooks: impl IntoIterator<Item = EndHook<crate::context::StepEndHookInput<In, T, E>>>,
) -> Result<T, StepError<E>> {
    let name = CallName::Send;
    let plain_input = match call.encoded_input() {
        Ok(bytes) => bytes.clone(),
        Err(cause) => defect_on_invalid(
            name,
            crate::wire::invalid_call(name, InvalidCallCode::InputRefused, "input", cause.clone()),
        ),
    };
    let end_hooks = match end_hooks_of(name, hooks) {
        Ok(hooks) => hooks,
        Err(invalid) => defect_on_invalid(name, invalid),
    };
    let spec = inner.specs.database_step(call.task_name());
    let retry = match spec.and_then(|s| s.stored_options.as_ref()) {
        Some(options) => match TextSlot::new(options.clone()) {
            Ok(slot) => RetryWire::ByTaskOptions { options: slot }.into(),
            Err(_) => RetryWire::NoRetry {}.into(),
        },
        None => RetryWire::NoRetry {}.into(),
    };
    let config = DatabaseStepConfig {
        retry,
        step_timeout: spec.map(|s| s.timeout),
        stored_value_limit: inner.specs.stored_value_limit,
    };
    let step = CoreDatabaseStepCall {
        task_name: call.task_name().to_owned(),
        plain_input,
        config,
        end_hooks,
    };
    let outcome = match inner.handle.run_database_step(step).await {
        Ok(outcome) => outcome,
        Err(err) => match inner.handle_body_error(name, err).await {
            Ok(outcome) => outcome,
            Err(invalid) => defect_on_invalid(name, invalid),
        },
    };
    decode_task_step_outcome::<T, E>(outcome)
}

fn build_child_request<In: Value, T: Value, E: HorsiesError>(
    inner: &DurableInner,
    call: &WorkflowCall<In, T, E>,
    when_parent_ends: ChildAtParentEnd,
    hooks: impl IntoIterator<
        Item = EndHook<crate::context::StepEndHookInput<In, T, crate::context::ChildError<E>>>,
    >,
) -> Result<DurableChildRequest, InvalidCall> {
    let name = CallName::Start;
    let options = call.options();
    if options.delay.is_some() || options.retention.is_some() {
        return Err(crate::wire::invalid_call(
            name,
            InvalidCallCode::InputRefused,
            "call",
            "delay and retention overrides are refused on child workflows".to_owned(),
        ));
    }
    let plain_input = call.encoded_input().clone().map_err(|cause| {
        crate::wire::invalid_call(name, InvalidCallCode::InputRefused, "input", cause)
    })?;
    let version = i16::try_from(call.workflow_version()).map_err(|_| {
        crate::wire::invalid_call(
            name,
            InvalidCallCode::CountOutOfRange,
            "version",
            "workflow version outside 1..=32,767".to_owned(),
        )
    })?;
    let spec = inner
        .specs
        .workflow(call.workflow_name(), call.workflow_version());
    let limit_key_text =
        limit_key_text_of(name, spec.and_then(|s| s.run_limit.as_ref()), call.input())?;
    let end_hooks = end_hooks_of(name, hooks)?;
    Ok(DurableChildRequest {
        workflow_name: call.workflow_name().to_owned(),
        version: Some(version),
        plain_input,
        priority_override: options.priority.map(i16::from),
        when_parent_ends: match when_parent_ends {
            ChildAtParentEnd::Cancel => CoreChildAtParentEnd::Cancel,
            ChildAtParentEnd::KeepRunning => CoreChildAtParentEnd::KeepRunning,
        },
        limit_key_text,
        end_hooks,
        deadline: crate::wire::workflow_start_deadline_of(name, options.deadline)?,
    })
}

pub(crate) async fn run_child<In: Value, T: Value, E: HorsiesError>(
    inner: &DurableInner,
    call: WorkflowCall<In, T, E>,
    hooks: impl IntoIterator<
        Item = EndHook<crate::context::StepEndHookInput<In, T, crate::context::ChildError<E>>>,
    >,
) -> RunEnd<T, E> {
    let request = match build_child_request(inner, &call, ChildAtParentEnd::Cancel, hooks) {
        Ok(request) => request,
        Err(invalid) => defect_on_invalid(CallName::Start, invalid),
    };
    let outcome = match inner.handle.run_child(request).await {
        Ok(outcome) => outcome,
        Err(err) => match inner.handle_body_error(CallName::Start, err).await {
            Ok(outcome) => outcome,
            Err(invalid) => defect_on_invalid(CallName::Start, invalid),
        },
    };
    decode_child_step_outcome::<T, E>(outcome)
}

pub(crate) async fn start_child<In: Value, T: Value, E: HorsiesError>(
    inner: &DurableInner,
    call: WorkflowCall<In, T, E>,
    when_parent_ends: ChildAtParentEnd,
    hooks: impl IntoIterator<
        Item = EndHook<crate::context::StepEndHookInput<In, T, crate::context::ChildError<E>>>,
    >,
) -> Pending<RunEnd<T, E>> {
    let request = match build_child_request(inner, &call, when_parent_ends, hooks) {
        Ok(request) => request,
        Err(invalid) => defect_on_invalid(CallName::Start, invalid),
    };
    let handle = match inner.handle.start_child(request).await {
        Ok(handle) => handle,
        Err(err) => match inner.handle_body_error(CallName::Start, err).await {
            Ok(handle) => handle,
            Err(invalid) => defect_on_invalid(CallName::Start, invalid),
        },
    };
    Pending::of_core(handle, decode_child_step_outcome::<T, E>)
}

// ---------------------------------------------------------------------------------------------------------------------
// Recorded send, start, signal, signal_or_start
// ---------------------------------------------------------------------------------------------------------------------

fn build_send_call<In: Value, T: Value, E: HorsiesError>(
    inner: &DurableInner,
    call_name: CallName,
    call: &TaskCall<In, T, E>,
    once: Option<&Once>,
) -> Result<SendCall, InvalidCall> {
    let plain_input = call.encoded_input().clone().map_err(|cause| {
        crate::wire::invalid_call(call_name, InvalidCallCode::InputRefused, "input", cause)
    })?;
    let options = call.options();
    let spec = inner.specs.task(call.task_name());
    let retention = options
        .retention
        .or_else(|| spec.map(|s| s.retention))
        .unwrap_or_else(Retention::forever);
    let max_attempts = spec
        .map(|s| crate::link::narrowed::<_, i16>("calls_durable.rs", s.max_attempts))
        .unwrap_or(1);
    let priority = options.priority.map(i16::from).unwrap_or(50);
    let declared_run_limit = declared_limit_wire_of(
        call_name,
        spec.and_then(|s| s.run_limit.as_ref()),
        call.input(),
        inner.handle.workflow_run_id(),
    )?;
    Ok(SendCall {
        task_run_id: None,
        task_name: crate::wire::text(call_name, "task", call.task_name())?,
        queue_override: options
            .queue
            .map(|q| crate::wire::text(call_name, "queue", q.name()))
            .transpose()?,
        priority: Small(priority),
        max_attempts: Small(max_attempts),
        retention: crate::wire::retention_wire(call_name, retention)?,
        plain_input: crate::wire::user_json(call_name, "input", plain_input)?,
        due: due_wire_of(call_name, options.delay)?,
        deadline: options
            .deadline
            .as_ref()
            .map(|d| task_deadline_wire_of(call_name, d))
            .transpose()?,
        once: once.map(|k| once_wire_of(call_name, k)).transpose()?,
        declared_run_limit,
        trace: None,
        sent_at: None,
    })
}

fn build_start_call<In: Value, T: Value, E: HorsiesError>(
    inner: &DurableInner,
    call_name: CallName,
    call: &WorkflowCall<In, T, E>,
    once: Option<&Once>,
) -> Result<(StartCall, RetentionWire), InvalidCall> {
    let plain_input = call.encoded_input().clone().map_err(|cause| {
        crate::wire::invalid_call(call_name, InvalidCallCode::InputRefused, "input", cause)
    })?;
    let options = call.options();
    let spec = inner
        .specs
        .workflow(call.workflow_name(), call.workflow_version());
    let retention = options
        .retention
        .or_else(|| spec.map(|s| s.retention))
        .unwrap_or_else(Retention::forever);
    let retention_wire = crate::wire::retention_wire(call_name, retention)?;
    let version = i16::try_from(call.workflow_version()).map_err(|_| {
        crate::wire::invalid_call(
            call_name,
            InvalidCallCode::CountOutOfRange,
            "version",
            "workflow version outside 1..=32,767".to_owned(),
        )
    })?;
    let deadline = match options.deadline {
        Some(duration) => StartDeadlineWire::AfterDue {
            duration: duration_micros(call_name, "deadline", duration)?,
        },
        None => StartDeadlineWire::OfVersion {},
    };
    let declared_run_limit = declared_limit_wire_of(
        call_name,
        spec.and_then(|s| s.run_limit.as_ref()),
        call.input(),
        inner.handle.workflow_run_id(),
    )?;
    let start = StartCall {
        workflow_run_id: None,
        workflow_name: crate::wire::text(call_name, "workflow", call.workflow_name())?,
        version: Some(Small(version)),
        priority_override: options.priority.map(|p| StepPriority(i16::from(p))),
        retention: retention_wire,
        plain_input: crate::wire::user_json(call_name, "input", plain_input)?,
        due: due_wire_of(call_name, options.delay)?,
        deadline,
        once: once.map(|k| once_wire_of(call_name, k)).transpose()?,
        declared_run_limit,
        trace: None,
        started_at: None,
    };
    Ok((start, retention_wire))
}

fn recorded_run_refusal_unkeyed(
    call: CallName,
    target_kind: NameKind,
    target_name: &str,
    limit_name: Option<&str>,
    refusal: RecordedRunRefusal,
) -> RecordedCallError {
    match refusal {
        RecordedRunRefusal::RunLimitFull {
            limit_name: refused_limit,
            ..
        } => RecordedCallError::RunLimitFull(RunLimitFull {
            limit: refused_limit,
            max_open: 0,
            subject: subject_named(call, target_kind, target_name),
            detail: "run limit is full".to_owned(),
        }),
        RecordedRunRefusal::InputRefused { cause } => RecordedCallError::InvalidCall(InvalidCall {
            code: InvalidCallCode::InputRefused,
            field: "input".to_owned(),
            subject: subject_named(call, target_kind, target_name),
            detail: cause,
        }),
        RecordedRunRefusal::KeyConflict { .. } => crate::link::defect(
            format!("{call:?}"),
            "unkeyed recorded call answered KeyConflict".to_owned(),
        ),
    }
}

fn recorded_run_refusal_keyed(
    call: CallName,
    target_kind: NameKind,
    target_name: &str,
    limit_name: Option<&str>,
    is_workflow: bool,
    refusal: RecordedRunRefusal,
) -> KeyedRecordedCallError {
    match refusal {
        RecordedRunRefusal::KeyConflict {
            existing_run_id, ..
        } => KeyedRecordedCallError::KeyConflict(KeyConflict {
            existing: match is_workflow {
                true => RunId::Workflow(WorkflowRunId::of_core(
                    horsies_core::refusal::WorkflowRunId::new(existing_run_id),
                )),
                false => RunId::Task(TaskRunId::of_core(horsies_core::refusal::TaskRunId::new(
                    existing_run_id,
                ))),
            },
            subject: subject_named(call, target_kind, target_name),
            detail: "idempotency key belongs to another request".to_owned(),
        }),
        RecordedRunRefusal::RunLimitFull {
            limit_name: refused_limit,
            ..
        } => {
            KeyedRecordedCallError::RunLimitFull(RunLimitFull {
                limit: refused_limit,
                max_open: 0,
                subject: subject_named(call, target_kind, target_name),
                detail: "run limit is full".to_owned(),
            })
        }
        RecordedRunRefusal::InputRefused { cause } => {
            KeyedRecordedCallError::InvalidCall(InvalidCall {
                code: InvalidCallCode::InputRefused,
                field: "input".to_owned(),
                subject: subject_named(call, target_kind, target_name),
                detail: cause,
            })
        }
    }
}

pub(crate) async fn send<In: Value, T: Value, E: HorsiesError>(
    inner: &DurableInner,
    call: TaskCall<In, T, E>,
) -> Result<Sent<TaskRunRef<In, T, E>>, RecordedCallError> {
    let task_name = call.task_name();
    let limit_name = inner
        .specs
        .task(task_name)
        .and_then(|s| s.run_limit.as_ref().map(|l| l.name));
    let wire = build_send_call(inner, CallName::Send, &call, None)
        .map_err(RecordedCallError::InvalidCall)?;
    let answer = inner
        .dispatch_named(CallName::Send, WireContextCall::Send(wire))
        .await
        .map_err(RecordedCallError::InvalidCall)?;
    match answer {
        ContextAnswer::Sent(RecordedSend::Sent { task_run_id, .. }) => Ok(Sent {
            run: TaskRunRef::of_parts(
                TaskRunId::of_core(horsies_core::refusal::TaskRunId::new(task_run_id)),
                task_name.to_owned(),
                RefCodec::typed(),
            ),
            replayed: false,
        }),
        ContextAnswer::Sent(RecordedSend::KeyReplayed { task_run_id, .. }) => Ok(Sent {
            run: TaskRunRef::of_parts(
                TaskRunId::of_core(horsies_core::refusal::TaskRunId::new(task_run_id)),
                task_name.to_owned(),
                RefCodec::typed(),
            ),
            replayed: true,
        }),
        ContextAnswer::Sent(RecordedSend::Refused(refusal)) => Err(recorded_run_refusal_unkeyed(
            CallName::Send,
            NameKind::Task,
            task_name,
            limit_name,
            refusal,
        )),
        other => unexpected_answer(CallName::Send, &other),
    }
}

pub(crate) async fn send_keyed<In: Value, T: Value, E: HorsiesError>(
    inner: &DurableInner,
    call: TaskCall<In, T, E>,
    key: Once,
) -> Result<Sent<TaskRunRef<In, T, E>>, KeyedRecordedCallError> {
    let task_name = call.task_name();
    let limit_name = inner
        .specs
        .task(task_name)
        .and_then(|s| s.run_limit.as_ref().map(|l| l.name));
    let wire = build_send_call(inner, CallName::Send, &call, Some(&key))
        .map_err(KeyedRecordedCallError::InvalidCall)?;
    let answer = inner
        .dispatch_named(CallName::Send, WireContextCall::Send(wire))
        .await
        .map_err(KeyedRecordedCallError::InvalidCall)?;
    match answer {
        ContextAnswer::Sent(RecordedSend::Sent { task_run_id, .. }) => Ok(Sent {
            run: TaskRunRef::of_parts(
                TaskRunId::of_core(horsies_core::refusal::TaskRunId::new(task_run_id)),
                task_name.to_owned(),
                RefCodec::typed(),
            ),
            replayed: false,
        }),
        ContextAnswer::Sent(RecordedSend::KeyReplayed { task_run_id, .. }) => Ok(Sent {
            run: TaskRunRef::of_parts(
                TaskRunId::of_core(horsies_core::refusal::TaskRunId::new(task_run_id)),
                task_name.to_owned(),
                RefCodec::typed(),
            ),
            replayed: true,
        }),
        ContextAnswer::Sent(RecordedSend::Refused(refusal)) => Err(recorded_run_refusal_keyed(
            CallName::Send,
            NameKind::Task,
            task_name,
            limit_name,
            false,
            refusal,
        )),
        other => unexpected_answer(CallName::Send, &other),
    }
}

pub(crate) async fn start<In: Value, T: Value, E: HorsiesError>(
    inner: &DurableInner,
    call: WorkflowCall<In, T, E>,
) -> Result<Started<WorkflowRunRef<In, T, E>>, RecordedCallError> {
    let wf_name = call.workflow_name();
    let version = call.workflow_version();
    let limit_name = inner
        .specs
        .workflow(wf_name, version)
        .and_then(|s| s.run_limit.as_ref().map(|l| l.name));
    let (wire, _) = build_start_call(inner, CallName::Start, &call, None)
        .map_err(RecordedCallError::InvalidCall)?;
    let answer = inner
        .dispatch_named(CallName::Start, WireContextCall::Start(wire))
        .await
        .map_err(RecordedCallError::InvalidCall)?;
    match answer {
        ContextAnswer::Started(RecordedStart::Started {
            workflow_run_id, ..
        }) => Ok(Started {
            run: WorkflowRunRef::of_parts(
                WorkflowRunId::of_core(horsies_core::refusal::WorkflowRunId::new(workflow_run_id)),
                wf_name.to_owned(),
                version,
                RefCodec::typed(),
            ),
            replayed: false,
        }),
        ContextAnswer::Started(RecordedStart::KeyReplayed {
            workflow_run_id, ..
        }) => Ok(Started {
            run: WorkflowRunRef::of_parts(
                WorkflowRunId::of_core(horsies_core::refusal::WorkflowRunId::new(workflow_run_id)),
                wf_name.to_owned(),
                version,
                RefCodec::typed(),
            ),
            replayed: true,
        }),
        ContextAnswer::Started(RecordedStart::Refused(refusal)) => {
            Err(recorded_run_refusal_unkeyed(
                CallName::Start,
                NameKind::Workflow,
                wf_name,
                limit_name,
                refusal,
            ))
        }
        other => unexpected_answer(CallName::Start, &other),
    }
}

pub(crate) async fn start_keyed<In: Value, T: Value, E: HorsiesError>(
    inner: &DurableInner,
    call: WorkflowCall<In, T, E>,
    key: Once,
) -> Result<Started<WorkflowRunRef<In, T, E>>, KeyedRecordedCallError> {
    let wf_name = call.workflow_name();
    let version = call.workflow_version();
    let limit_name = inner
        .specs
        .workflow(wf_name, version)
        .and_then(|s| s.run_limit.as_ref().map(|l| l.name));
    let (wire, _) = build_start_call(inner, CallName::Start, &call, Some(&key))
        .map_err(KeyedRecordedCallError::InvalidCall)?;
    let answer = inner
        .dispatch_named(CallName::Start, WireContextCall::Start(wire))
        .await
        .map_err(KeyedRecordedCallError::InvalidCall)?;
    match answer {
        ContextAnswer::Started(RecordedStart::Started {
            workflow_run_id, ..
        }) => Ok(Started {
            run: WorkflowRunRef::of_parts(
                WorkflowRunId::of_core(horsies_core::refusal::WorkflowRunId::new(workflow_run_id)),
                wf_name.to_owned(),
                version,
                RefCodec::typed(),
            ),
            replayed: false,
        }),
        ContextAnswer::Started(RecordedStart::KeyReplayed {
            workflow_run_id, ..
        }) => Ok(Started {
            run: WorkflowRunRef::of_parts(
                WorkflowRunId::of_core(horsies_core::refusal::WorkflowRunId::new(workflow_run_id)),
                wf_name.to_owned(),
                version,
                RefCodec::typed(),
            ),
            replayed: true,
        }),
        ContextAnswer::Started(RecordedStart::Refused(refusal)) => Err(recorded_run_refusal_keyed(
            CallName::Start,
            NameKind::Workflow,
            wf_name,
            limit_name,
            true,
            refusal,
        )),
        other => unexpected_answer(CallName::Start, &other),
    }
}

fn signal_sent_of_answer<R>(answer: SignalSendAnswer, retention: RetentionWire) -> SignalSent<R> {
    match answer {
        SignalSendAnswer::Accepted {
            delivery,
            buffered,
            sent,
            ..
        } => {
            let delivery = crate::convert::signal_delivery_of(delivery);
            let buffered = matches!(delivery, SignalDelivery::Buffered).then_some(buffered);
            SignalSent::of_core_with_retention(sent, delivery, buffered, retention)
        }
        SignalSendAnswer::AlreadyApplied {
            delivery,
            buffered,
            sent,
            ..
        } => SignalSent::of_core_with_retention(
            sent,
            crate::convert::signal_delivery_of(delivery),
            buffered,
            retention,
        ),
        SignalSendAnswer::Duplicate { sent, .. } => {
            SignalSent::of_core_with_retention(sent, SignalDelivery::Duplicate, None, retention)
        }
    }
}

fn recorded_signal_refusal_of(
    call: CallName,
    run_id: Uuid,
    refusal: RecordedSignalRefusal,
) -> RecordedSignalError {
    let subject = subject_wf(call, run_id);
    match refusal {
        RecordedSignalRefusal::Absent(WorkflowAbsenceReason::RunNotFound) => {
            RecordedSignalError::RunNotFound(RunNotFound {
                subject,
                detail: format!("workflow run {run_id} not found"),
            })
        }
        RecordedSignalRefusal::Absent(WorkflowAbsenceReason::RunDroppedByRetention) => {
            RecordedSignalError::RunDroppedByRetention(RunDroppedByRetention {
                subject,
                detail: format!("workflow run {run_id} was dropped by retention"),
            })
        }
        RecordedSignalRefusal::Absent(WorkflowAbsenceReason::RunNotFoundMayStillCommit) => {
            RecordedSignalError::RunNotFoundMayStillCommit(RunNotFoundMayStillCommit {
                subject,
                detail: format!("workflow run {run_id} not found yet and may still commit"),
            })
        }
        RecordedSignalRefusal::Signal(CoreSignalRefusal::RunEnding) => {
            RecordedSignalError::SignalRefusedWorkflowRunEnding(SignalRefusedWorkflowRunEnding {
                subject,
                detail: "target workflow run is ending".to_owned(),
            })
        }
        RecordedSignalRefusal::Signal(CoreSignalRefusal::RunEnded { end, ended_at }) => {
            RecordedSignalError::RunAlreadyEnded(RunAlreadyEnded {
                end: crate::mirror::run_end_kind_of_core(end),
                ended_at,
                subject,
                detail: "target workflow run has ended".to_owned(),
            })
        }
        RecordedSignalRefusal::Signal(CoreSignalRefusal::RunOfAnotherDefinition { found }) => {
            RecordedSignalError::RunOfAnotherDefinition(RunOfAnotherDefinition {
                found: NamedTarget {
                    kind: NameKind::Workflow,
                    name: found.as_str().to_owned(),
                },
                subject,
                detail: "target workflow run belongs to another definition".to_owned(),
            })
        }
        RecordedSignalRefusal::Signal(CoreSignalRefusal::NotDeclared) => {
            RecordedSignalError::InvalidCall(InvalidCall {
                code: InvalidCallCode::SignalNotDeclared,
                field: "signal".to_owned(),
                subject,
                detail: "signal is not declared on target workflow".to_owned(),
            })
        }
        RecordedSignalRefusal::Signal(CoreSignalRefusal::BufferFull { buffer_limit }) => {
            RecordedSignalError::SignalBufferFull(SignalBufferFull {
                buffer_limit,
                subject,
                detail: format!("signal buffer is full (limit {buffer_limit})"),
            })
        }
        RecordedSignalRefusal::Signal(CoreSignalRefusal::DedupKeyConflict { first_sent_at }) => {
            RecordedSignalError::SignalDedupKeyConflict(SignalDedupKeyConflict {
                first_sent_at,
                subject,
                detail: "dedup key already used for a different signal".to_owned(),
            })
        }
        RecordedSignalRefusal::Signal(CoreSignalRefusal::PayloadOverLimit {
            stored_bytes,
            limit_bytes,
        }) => RecordedSignalError::InvalidCall(InvalidCall {
            code: InvalidCallCode::ValueTooLarge,
            field: "payload".to_owned(),
            subject,
            detail: format!("signal payload {stored_bytes} bytes exceeds limit {limit_bytes}"),
        }),
    }
}

pub(crate) async fn signal<In, T, E, P: Value, R: Send + 'static>(
    inner: &DurableInner,
    run: &WorkflowRunRef<In, T, E>,
    signal: SignalCall<P, R>,
) -> Result<SignalSent<R>, RecordedSignalError> {
    let call = CallName::Signal;
    let (signal_name, payload, match_key, dedup_key) = signal.parts();
    let payload_bytes = serde_json::to_vec(&payload).map_err(|err| {
        RecordedSignalError::InvalidCall(crate::wire::invalid_call(
            call,
            InvalidCallCode::InputRefused,
            "payload",
            err.to_string(),
        ))
    })?;
    let target = run_location_wire(
        call,
        &inner.specs,
        run.id().to_core().uuid(),
        run.workflow_name(),
        run.workflow_version(),
    )
    .map_err(RecordedSignalError::InvalidCall)?;
    let retention = target.retention;
    let wire = WireSignalCall {
        target,
        expected_workflow_name: crate::wire::text(call, "workflow", run.workflow_name())
            .map_err(RecordedSignalError::InvalidCall)?,
        signal_name: crate::wire::text(call, "signal", signal_name)
            .map_err(RecordedSignalError::InvalidCall)?,
        payload: crate::wire::user_json(call, "payload", payload_bytes)
            .map_err(RecordedSignalError::InvalidCall)?,
        match_key: match_key_wire(call, match_key).map_err(RecordedSignalError::InvalidCall)?,
        dedup: dedup_wire(call, dedup_key).map_err(RecordedSignalError::InvalidCall)?,
        request_id: Uuid::nil(),
    };
    let answer = inner
        .dispatch_named(call, WireContextCall::Signal(wire))
        .await
        .map_err(RecordedSignalError::InvalidCall)?;
    match answer {
        ContextAnswer::Signalled(RecordedSignal::Accepted { answer, .. }) => {
            Ok(signal_sent_of_answer(answer, retention))
        }
        ContextAnswer::Signalled(RecordedSignal::Refused(refusal)) => Err(
            recorded_signal_refusal_of(call, run.id().to_core().uuid(), refusal),
        ),
        other => unexpected_answer(call, &other),
    }
}

pub(crate) async fn signal_or_start<
    In: Value,
    T: Value,
    E: HorsiesError,
    P: Value,
    R: Send + 'static,
>(
    inner: &DurableInner,
    call: WorkflowCall<In, T, E>,
    key: Once,
    signal: SignalCall<P, R>,
) -> Result<SignaledOrStarted<WorkflowRunRef<In, T, E>, SignalSent<R>>, RecordedSignalOrStartError>
{
    let call_name = CallName::SignalOrStart;
    let wf_name = call.workflow_name();
    let version = call.workflow_version();
    let limit_name = inner
        .specs
        .workflow(wf_name, version)
        .and_then(|s| s.run_limit.as_ref().map(|l| l.name));
    let (start_wire, retention) = build_start_call(inner, call_name, &call, Some(&key))
        .map_err(RecordedSignalOrStartError::InvalidCall)?;
    let (signal_name, payload, match_key, dedup_key) = signal.parts();
    let payload_bytes = serde_json::to_vec(&payload).map_err(|err| {
        RecordedSignalOrStartError::InvalidCall(crate::wire::invalid_call(
            call_name,
            InvalidCallCode::InputRefused,
            "payload",
            err.to_string(),
        ))
    })?;
    let wire = SignalOrStartCall {
        start: start_wire,
        signal_name: crate::wire::text(call_name, "signal", signal_name)
            .map_err(RecordedSignalOrStartError::InvalidCall)?,
        payload: crate::wire::user_json(call_name, "payload", payload_bytes)
            .map_err(RecordedSignalOrStartError::InvalidCall)?,
        match_key: match_key_wire(call_name, match_key)
            .map_err(RecordedSignalOrStartError::InvalidCall)?,
        dedup: dedup_wire(call_name, dedup_key).map_err(RecordedSignalOrStartError::InvalidCall)?,
    };
    let answer = inner
        .dispatch_named(call_name, WireContextCall::SignalOrStart(wire))
        .await
        .map_err(RecordedSignalOrStartError::InvalidCall)?;
    match answer {
        ContextAnswer::SignalOrStarted(RecordedSignalOrStart::StartedWithSignal {
            workflow_run_id,
            delivery,
            buffered,
            sent,
            ..
        }) => {
            let delivery = crate::convert::signal_delivery_of(delivery);
            let buffered = matches!(delivery, SignalDelivery::Buffered).then_some(buffered);
            Ok(SignaledOrStarted {
                run: WorkflowRunRef::of_parts(
                    WorkflowRunId::of_core(horsies_core::refusal::WorkflowRunId::new(
                        workflow_run_id,
                    )),
                    wf_name.to_owned(),
                    version,
                    RefCodec::typed(),
                ),
                started: true,
                signal: SignalSent::of_core_with_retention(sent, delivery, buffered, retention),
            })
        }
        ContextAnswer::SignalOrStarted(RecordedSignalOrStart::SignaledOpenRun {
            workflow_run_id,
            answer,
            ..
        }) => Ok(SignaledOrStarted {
            run: WorkflowRunRef::of_parts(
                WorkflowRunId::of_core(horsies_core::refusal::WorkflowRunId::new(workflow_run_id)),
                wf_name.to_owned(),
                version,
                RefCodec::typed(),
            ),
            started: false,
            signal: signal_sent_of_answer(answer, retention),
        }),
        ContextAnswer::SignalOrStarted(RecordedSignalOrStart::Refused(refusal)) => Err(
            recorded_signal_or_start_refusal_of(call_name, wf_name, limit_name, refusal),
        ),
        other => unexpected_answer(call_name, &other),
    }
}

fn recorded_signal_or_start_refusal_of(
    call: CallName,
    wf_name: &str,
    limit_name: Option<&str>,
    refusal: RecordedSignalOrStartRefusal,
) -> RecordedSignalOrStartError {
    let subject = subject_named(call, NameKind::Workflow, wf_name);
    match refusal {
        RecordedSignalOrStartRefusal::KeyRunEnding { workflow_run_id } => {
            RecordedSignalOrStartError::KeyRunEnding(KeyRunEnding {
                run: WorkflowRunId::of_core(horsies_core::refusal::WorkflowRunId::new(
                    workflow_run_id,
                )),
                subject,
                detail: "key's workflow run is ending".to_owned(),
            })
        }
        RecordedSignalOrStartRefusal::KeyRunEndedInsideWindow {
            workflow_run_id,
            window_ends_at: Some(window_ends_at),
        } => RecordedSignalOrStartError::KeyRunEndedInsideWindow(KeyRunEndedInsideWindow {
            ended_run: WorkflowRunId::of_core(horsies_core::refusal::WorkflowRunId::new(
                workflow_run_id,
            )),
            window_ends_at,
            subject,
            detail: "key's workflow run ended inside its key window".to_owned(),
        }),
        RecordedSignalOrStartRefusal::KeyRunEndedInsideWindow {
            workflow_run_id,
            window_ends_at: None,
        } => RecordedSignalOrStartError::KeyRunEndedKeyKeptForever(KeyRunEndedKeyKeptForever {
            ended_run: WorkflowRunId::of_core(horsies_core::refusal::WorkflowRunId::new(
                workflow_run_id,
            )),
            subject,
            detail: "key's workflow run ended and its key is kept forever".to_owned(),
        }),
        RecordedSignalOrStartRefusal::Start(RecordedRunRefusal::KeyConflict {
            existing_run_id,
            ..
        }) => RecordedSignalOrStartError::KeyConflict(KeyConflict {
            existing: RunId::Workflow(WorkflowRunId::of_core(
                horsies_core::refusal::WorkflowRunId::new(existing_run_id),
            )),
            subject,
            detail: "idempotency key belongs to another request".to_owned(),
        }),
        RecordedSignalOrStartRefusal::Start(RecordedRunRefusal::RunLimitFull {
            limit_name: refused_limit,
            ..
        }) => {
            RecordedSignalOrStartError::RunLimitFull(RunLimitFull {
                limit: refused_limit,
                max_open: 0,
                subject,
                detail: "run limit is full".to_owned(),
            })
        }
        RecordedSignalOrStartRefusal::Start(RecordedRunRefusal::InputRefused { cause }) => {
            RecordedSignalOrStartError::InvalidCall(InvalidCall {
                code: InvalidCallCode::InputRefused,
                field: "input".to_owned(),
                subject,
                detail: cause,
            })
        }
        RecordedSignalOrStartRefusal::Signal(CoreSignalRefusal::BufferFull { buffer_limit }) => {
            RecordedSignalOrStartError::SignalBufferFull(SignalBufferFull {
                buffer_limit,
                subject,
                detail: format!("signal buffer is full (limit {buffer_limit})"),
            })
        }
        RecordedSignalOrStartRefusal::Signal(CoreSignalRefusal::DedupKeyConflict {
            first_sent_at,
        }) => RecordedSignalOrStartError::SignalDedupKeyConflict(SignalDedupKeyConflict {
            first_sent_at,
            subject,
            detail: "dedup key already used for a different signal".to_owned(),
        }),
        RecordedSignalOrStartRefusal::Signal(other) => {
            RecordedSignalOrStartError::InvalidCall(InvalidCall {
                code: InvalidCallCode::SignalNotDeclared,
                field: "signal".to_owned(),
                subject,
                detail: format!("signal refused: {other:?}"),
            })
        }
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Recorded reads (published), publish, reply
// ---------------------------------------------------------------------------------------------------------------------

pub(crate) async fn published_task<In, T, E, V: Value>(
    inner: &DurableInner,
    run: &TaskRunRef<In, T, E>,
    value: PublishedValue<V>,
) -> Result<Option<V>, ValueReadError<RecordedReadRefusal>> {
    let call = CallName::Published;
    let id = run.id().to_core().uuid();
    let target = task_location_wire(call, &inner.specs, id, run.task_name())
        .map_err(|invalid| ValueReadError::Refused(RecordedReadRefusal::InvalidCall(invalid)))?;
    let wire = ReadOtherRunCall {
        target: ReadTargetWire::TaskRun {
            run: target,
            task_name: crate::wire::text(call, "task", run.task_name()).map_err(|invalid| {
                ValueReadError::Refused(RecordedReadRefusal::InvalidCall(invalid))
            })?,
        },
        what: ReadWhatWire::PublishedValue {
            value_name: crate::wire::text(call, "value", value.name()).map_err(|invalid| {
                ValueReadError::Refused(RecordedReadRefusal::InvalidCall(invalid))
            })?,
        },
    };
    let answer = inner
        .dispatch_named(call, WireContextCall::ReadOtherRun(wire))
        .await
        .map_err(|invalid| ValueReadError::Refused(RecordedReadRefusal::InvalidCall(invalid)))?;
    match answer {
        ContextAnswer::Read(RecordedRead::NotPublished) => Ok(None),
        ContextAnswer::Read(RecordedRead::TaskPublished { stored_value, .. }) => {
            let ctx = CoreCodecContext {
                root: CoreCodecRoot::TaskRun(horsies_core::refusal::TaskRunId::new(id)),
                role: CoreCodecRole::PublishedValue,
            };
            let plain = decode_stored_bytes_plain(inner.codec.as_ref(), &stored_value, &ctx, call)
                .map_err(ValueReadError::ValueErased)?;
            let decoded = serde_json::from_slice::<V>(&plain).unwrap_or_else(|cause| {
                crate::link::defect(
                    "published".to_owned(),
                    format!("stored published value did not decode as expected type: {cause}"),
                )
            });
            Ok(Some(decoded))
        }
        ContextAnswer::Read(RecordedRead::Refused(refusal)) => Err(ValueReadError::Refused(
            read_refusal_of_core(call, NameKind::Task, subject_task(call, id), refusal),
        )),
        other => unexpected_answer(call, &other),
    }
}

pub(crate) async fn published_workflow<In, T, E, V: Value>(
    inner: &DurableInner,
    run: &WorkflowRunRef<In, T, E>,
    value: PublishedValue<V>,
) -> Result<Option<V>, ValueReadError<RecordedReadRefusal>> {
    let call = CallName::Published;
    let id = run.id().to_core().uuid();
    let target = run_location_wire(
        call,
        &inner.specs,
        id,
        run.workflow_name(),
        run.workflow_version(),
    )
    .map_err(|invalid| ValueReadError::Refused(RecordedReadRefusal::InvalidCall(invalid)))?;
    let wire = ReadOtherRunCall {
        target: ReadTargetWire::WorkflowRun {
            run: target,
            workflow_name: crate::wire::text(call, "workflow", run.workflow_name()).map_err(
                |invalid| ValueReadError::Refused(RecordedReadRefusal::InvalidCall(invalid)),
            )?,
        },
        what: ReadWhatWire::PublishedValue {
            value_name: crate::wire::text(call, "value", value.name()).map_err(|invalid| {
                ValueReadError::Refused(RecordedReadRefusal::InvalidCall(invalid))
            })?,
        },
    };
    let answer = inner
        .dispatch_named(call, WireContextCall::ReadOtherRun(wire))
        .await
        .map_err(|invalid| ValueReadError::Refused(RecordedReadRefusal::InvalidCall(invalid)))?;
    match answer {
        ContextAnswer::Read(RecordedRead::NotPublished) => Ok(None),
        ContextAnswer::Read(RecordedRead::WorkflowPublished {
            stored_value,
            codec_root,
            ..
        }) => {
            let ctx = CoreCodecContext {
                root: CoreCodecRoot::WorkflowRun(horsies_core::refusal::WorkflowRunId::new(
                    codec_root,
                )),
                role: CoreCodecRole::PublishedValue,
            };
            let plain = decode_stored_bytes_plain(inner.codec.as_ref(), &stored_value, &ctx, call)
                .map_err(ValueReadError::ValueErased)?;
            let decoded = serde_json::from_slice::<V>(&plain).unwrap_or_else(|cause| {
                crate::link::defect(
                    "published".to_owned(),
                    format!("stored published value did not decode as expected type: {cause}"),
                )
            });
            Ok(Some(decoded))
        }
        ContextAnswer::Read(RecordedRead::Refused(refusal)) => Err(ValueReadError::Refused(
            read_refusal_of_core(call, NameKind::Workflow, subject_wf(call, id), refusal),
        )),
        other => unexpected_answer(call, &other),
    }
}

pub(crate) async fn publish<V: Value>(
    inner: &DurableInner,
    value: PublishedValue<V>,
    current: V,
) -> Result<(), InvalidCall> {
    let call = CallName::Publish;
    let plain = serde_json::to_vec(&current).map_err(|err| {
        crate::wire::invalid_call(
            call,
            InvalidCallCode::InputRefused,
            "current",
            err.to_string(),
        )
    })?;
    match inner.handle.publish(value.name().to_owned(), plain).await {
        Ok(()) => Ok(()),
        Err(err) => inner.handle_body_error(call, err).await,
    }
}

pub(crate) async fn reply<P, R: Value>(
    inner: &DurableInner,
    received: &SignalReceived<P, R>,
    value: R,
) -> Result<(), SignalAlreadyReplied> {
    let call = CallName::Reply;
    let plain = match serde_json::to_vec(&value) {
        Ok(bytes) => bytes,
        Err(err) => defect_on_invalid(
            call,
            crate::wire::invalid_call(
                call,
                InvalidCallCode::InputRefused,
                "value",
                err.to_string(),
            ),
        ),
    };
    let outcome = match inner.handle.reply(received.core.clone(), plain).await {
        Ok(outcome) => outcome,
        Err(err) => match inner.handle_body_error(call, err).await {
            Ok(outcome) => outcome,
            Err(invalid) => defect_on_invalid(call, invalid),
        },
    };
    match outcome {
        RecordedReply::Replied => Ok(()),
        RecordedReply::AlreadyReplied { replied_at_micros } => {
            let Some(replied_at) = DateTime::from_timestamp_micros(replied_at_micros) else {
                crate::link::defect(
                    "signal reply".to_owned(),
                    format!("replied_at of {replied_at_micros} microseconds is not an instant"),
                )
            };
            Err(SignalAlreadyReplied {
                replied_at,
                subject: subject_none(call),
                detail: "signal already has a reply".to_owned(),
            })
        }
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Sleep, stop_steps, record, now, new_id, patch_applies, segments
// ---------------------------------------------------------------------------------------------------------------------

pub(crate) async fn sleep(inner: &DurableInner, until: Bound) {
    let call = CallName::Wait;
    let target = match bound_to_timer(call, "until", until) {
        Ok(target) => target,
        Err(invalid) => defect_on_invalid(call, invalid),
    };
    if let Err(err) = inner.handle.sleep(DurableSleepRequest { target }).await {
        if let Err(invalid) = inner.handle_body_error::<()>(call, err).await {
            defect_on_invalid(call, invalid);
        }
    }
}

pub(crate) async fn stop_steps(inner: &DurableInner, handles: Vec<DurableHandle>) {
    let call = CallName::CancelRun;
    if let Err(err) = inner.handle.stop_steps(handles).await {
        if let Err(invalid) = inner.handle_body_error::<()>(call, err).await {
            defect_on_invalid(call, invalid);
        }
    }
}

pub(crate) async fn record<V: Value>(
    inner: &DurableInner,
    compute: impl FnOnce() -> V + Send,
) -> Result<V, InvalidCall> {
    let call = CallName::Publish;
    let begun = match inner.handle.record_begin().await {
        Ok(begun) => begun,
        Err(err) => inner.handle_body_error(call, err).await?,
    };
    let outcome = match begun {
        RecordBegun::Recorded(outcome) => outcome,
        RecordBegun::ComputeNow(slot) => {
            let computed = match std::panic::catch_unwind(AssertUnwindSafe(compute)) {
                Ok(value) => {
                    let bytes = serde_json::to_vec(&value).map_err(|err| {
                        crate::wire::invalid_call(
                            call,
                            InvalidCallCode::InputRefused,
                            "compute",
                            err.to_string(),
                        )
                    })?;
                    RecordComputed::Value(bytes)
                }
                Err(payload) => RecordComputed::Raised {
                    error_type: horsies_core::refusal::BoundedText::new("panic"),
                    message: horsies_core::refusal::BoundedText::new(&panic_payload_text(
                        payload.as_ref(),
                    )),
                },
            };
            match inner.handle.record_finish(slot, computed).await {
                Ok(outcome) => outcome,
                Err(err) => inner.handle_body_error(call, err).await?,
            }
        }
    };
    match outcome {
        DurableStepOutcome::Succeeded(bytes) => match serde_json::from_slice::<V>(&bytes) {
            Ok(value) => Ok(value),
            Err(cause) => crate::link::defect(
                "record".to_owned(),
                format!("recorded value did not decode as expected type: {cause}"),
            ),
        },
        DurableStepOutcome::Failed {
            error_code,
            error_message,
            ..
        } if error_code == "VALUE_TOO_LARGE_TO_RECORD" => Err(crate::wire::invalid_call(
            call,
            InvalidCallCode::ValueTooLarge,
            "compute",
            error_message.unwrap_or(error_code),
        )),
        other => crate::link::defect(
            "record".to_owned(),
            format!("unexpected recorded value outcome {other:?}"),
        ),
    }
}

fn panic_payload_text(payload: &(dyn std::any::Any + Send)) -> String {
    match (
        payload.downcast_ref::<&str>(),
        payload.downcast_ref::<String>(),
    ) {
        (Some(text), _) => (*text).to_owned(),
        (None, Some(text)) => text.clone(),
        (None, None) => "non-string panic payload".to_owned(),
    }
}

pub(crate) async fn now(inner: &DurableInner) -> DateTime<Utc> {
    let call = CallName::DatabaseTime;
    match inner.handle.now().await {
        Ok(instant) => instant,
        Err(err) => match inner.handle_body_error(call, err).await {
            Ok(instant) => instant,
            Err(invalid) => defect_on_invalid(call, invalid),
        },
    }
}

pub(crate) async fn new_id(inner: &DurableInner) -> Uuid {
    let call = CallName::Start;
    match inner.handle.new_id().await {
        Ok(id) => id,
        Err(err) => match inner.handle_body_error(call, err).await {
            Ok(id) => id,
            Err(invalid) => defect_on_invalid(call, invalid),
        },
    }
}

pub(crate) async fn patch_applies(inner: &DurableInner, patch_name: &str) -> bool {
    let call = CallName::Start;
    match inner.handle.patch_applies(patch_name.to_owned()).await {
        Ok(applies) => applies,
        Err(err) => match inner.handle_body_error(call, err).await {
            Ok(applies) => applies,
            Err(invalid) => defect_on_invalid(call, invalid),
        },
    }
}

pub(crate) fn segment_steps_left(inner: &DurableInner) -> u32 {
    match inner.handle.segment_steps_left() {
        Ok(left) => left,
        Err(err) => crate::link::defect("segment_steps_left".to_owned(), err.to_string()),
    }
}

pub(crate) fn new_segment<In: Value>(
    inner: &DurableInner,
    target_workflow: &'static str,
    target_version: u16,
    input: &In,
) -> Result<NewSegment, NewSegmentWithOpenSteps> {
    let call = CallName::Start;
    if target_workflow != inner.workflow_name {
        crate::link::defect(
            "new_segment".to_owned(),
            format!(
                "new_segment target workflow `{target_workflow}` differs from `{}`",
                inner.workflow_name
            ),
        );
    }
    let Ok(version_i16) = i16::try_from(target_version) else {
        crate::link::defect(
            "new_segment".to_owned(),
            format!("target version {target_version} exceeds i16::MAX"),
        )
    };
    let carry = match serde_json::to_vec(input) {
        Ok(bytes) => bytes,
        Err(cause) => crate::link::defect(
            "new_segment".to_owned(),
            format!("new_segment carry input did not encode: {cause}"),
        ),
    };
    match inner
        .handle
        .new_segment_of(target_workflow, carry, Some(version_i16))
    {
        Ok(DurableBodyResult::NewSegment {
            carry_bytes,
            target_version,
        }) => Ok(NewSegment::of_parts(carry_bytes, target_version)),
        Ok(other) => crate::link::defect(
            "new_segment".to_owned(),
            format!("unexpected body result from new_segment: {other:?}"),
        ),
        Err(DurableBodyError::NewSegment(NewSegmentError::NewSegmentWithOpenSteps {
            open_steps,
        })) => Err(NewSegmentWithOpenSteps {
            open_steps: crate::link::narrowed::<_, u32>("calls_durable.rs", open_steps),
            subject: subject_none(call),
            detail: format!("{open_steps} open step(s) remain in the current segment"),
        }),
        Err(other) => crate::link::defect("new_segment".to_owned(), other.to_string()),
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Recorded commands
// ---------------------------------------------------------------------------------------------------------------------

fn running_steps_wire(steps: RunningSteps) -> EndingTaskPolicyWire {
    match steps {
        RunningSteps::StopRunningSteps => EndingTaskPolicyWire::IncludeRunning,
        RunningSteps::LetRunningStepsFinish => EndingTaskPolicyWire::WaitingOrClaimedOnly,
    }
}

fn cancel_scope_wire(scope: CancelScope) -> CancelScopeWire {
    match scope {
        CancelScope::OnlyIfNotRunning => CancelScopeWire::OnlyIfNotRunning,
        CancelScope::StopIfRunning => CancelScopeWire::StopIfRunning,
    }
}

fn command_applied_of_recorded(answer: CommandAnswer) -> CommandApplied {
    match answer {
        CommandAnswer::Applied { applied_at } | CommandAnswer::AlreadyApplied { applied_at } => {
            CommandApplied::Applied { applied_at }
        }
        CommandAnswer::AlreadyInTargetState { .. } => CommandApplied::AlreadyInTargetState,
        CommandAnswer::VersionMoveRecorded { applied_at, .. } => {
            CommandApplied::Applied { applied_at }
        }
    }
}

fn map_simple_wf_command_refusal(
    call: CallName,
    id: Uuid,
    refusal: CommandRefusal,
) -> RecordedCommandError<CommandNotAllowedInState> {
    let subject = subject_wf(call, id);
    match refusal {
        CommandRefusal::RunAlreadyEnded { state, ended_at } => {
            RecordedCommandError::RunAlreadyEnded(RunAlreadyEnded {
                end: run_end_kind_of_core_wf_state(state),
                ended_at,
                subject,
                detail: format!("workflow run {id} already ended"),
            })
        }
        CommandRefusal::NotAllowedInState { state } => {
            RecordedCommandError::Command(CommandNotAllowedInState {
                state: RunStateCode::Workflow(wf_state_code_of(state)),
                subject,
                detail: format!("command not allowed in state {state:?}"),
            })
        }
        CommandRefusal::CommandOnOwnRun => RecordedCommandError::CommandOnOwnRun(CommandOnOwnRun {
            subject,
            detail: "durable function cannot command its own run".to_owned(),
        }),
        other => crate::link::defect(
            format!("{call:?}"),
            format!("unexpected command refusal {other:?}"),
        ),
    }
}

async fn run_simple_wf_command(
    inner: &DurableInner,
    call: CallName,
    id: Uuid,
    workflow_name: &str,
    workflow_version: u16,
    action: CommandActionWire,
    reason: &str,
) -> Result<CommandApplied, RecordedCommandError<CommandNotAllowedInState>> {
    let target = run_location_wire(call, &inner.specs, id, workflow_name, workflow_version)
        .map_err(|invalid| {
            RecordedCommandError::Refused(RecordedReadRefusal::InvalidCall(invalid))
        })?;
    let wire = CommandCall {
        target,
        action,
        reason: crate::wire::text(call, "reason", reason).map_err(|invalid| {
            RecordedCommandError::Refused(RecordedReadRefusal::InvalidCall(invalid))
        })?,
    };
    let answer = inner
        .dispatch_named(call, WireContextCall::CommandWorkflowRun(wire))
        .await
        .map_err(|invalid| {
            RecordedCommandError::Refused(RecordedReadRefusal::InvalidCall(invalid))
        })?;
    match answer {
        ContextAnswer::Commanded(RecordedWorkflowCommand::Answered(ans)) => {
            Ok(command_applied_of_recorded(ans))
        }
        ContextAnswer::Commanded(RecordedWorkflowCommand::Refused(refusal)) => {
            Err(map_simple_wf_command_refusal(call, id, refusal))
        }
        ContextAnswer::Commanded(RecordedWorkflowCommand::Absent(reason)) => Err(
            RecordedCommandError::Refused(absence_to_recorded_read(call, id, reason)),
        ),
        other => unexpected_answer(call, &other),
    }
}

pub(crate) async fn pause<In, T, E>(
    inner: &DurableInner,
    run: &WorkflowRunRef<In, T, E>,
    reason: &str,
) -> Result<CommandApplied, RecordedCommandError<CommandNotAllowedInState>> {
    run_simple_wf_command(
        inner,
        CallName::PauseWorkflowRun,
        run.id().to_core().uuid(),
        run.workflow_name(),
        run.workflow_version(),
        CommandActionWire::Pause {},
        reason,
    )
    .await
}

pub(crate) async fn resume<In, T, E>(
    inner: &DurableInner,
    run: &WorkflowRunRef<In, T, E>,
    reason: &str,
) -> Result<CommandApplied, RecordedCommandError<CommandNotAllowedInState>> {
    run_simple_wf_command(
        inner,
        CallName::ResumeWorkflowRun,
        run.id().to_core().uuid(),
        run.workflow_name(),
        run.workflow_version(),
        CommandActionWire::Resume {},
        reason,
    )
    .await
}

pub(crate) async fn fail<In, T, E>(
    inner: &DurableInner,
    run: &WorkflowRunRef<In, T, E>,
    running_steps: RunningSteps,
    reason: &str,
) -> Result<CommandApplied, RecordedCommandError<CommandNotAllowedInState>> {
    run_simple_wf_command(
        inner,
        CallName::FailWorkflowRun,
        run.id().to_core().uuid(),
        run.workflow_name(),
        run.workflow_version(),
        CommandActionWire::Fail {
            running_steps: running_steps_wire(running_steps),
        },
        reason,
    )
    .await
}

pub(crate) async fn cancel_workflow<In, T, E>(
    inner: &DurableInner,
    run: &WorkflowRunRef<In, T, E>,
    running_steps: RunningSteps,
    reason: &str,
) -> Result<CommandApplied, RecordedCommandError<CommandNotAllowedInState>> {
    run_simple_wf_command(
        inner,
        CallName::CancelRun,
        run.id().to_core().uuid(),
        run.workflow_name(),
        run.workflow_version(),
        CommandActionWire::Cancel {
            running_steps: running_steps_wire(running_steps),
        },
        reason,
    )
    .await
}

pub(crate) async fn cancel_task<In, T, E>(
    inner: &DurableInner,
    run: &TaskRunRef<In, T, E>,
    scope: CancelScope,
    reason: &str,
) -> Result<CommandApplied, RecordedCommandError<TaskCancelRefusal>> {
    let call = CallName::CancelRun;
    let id = run.id().to_core().uuid();
    let target =
        task_location_wire(call, &inner.specs, id, run.task_name()).map_err(|invalid| {
            RecordedCommandError::Refused(RecordedReadRefusal::InvalidCall(invalid))
        })?;
    let wire = CancelTaskCall {
        target,
        scope: cancel_scope_wire(scope),
        reason: crate::wire::text(call, "reason", reason).map_err(|invalid| {
            RecordedCommandError::Refused(RecordedReadRefusal::InvalidCall(invalid))
        })?,
    };
    let answer = inner
        .dispatch_named(call, WireContextCall::CancelTaskRun(wire))
        .await
        .map_err(|invalid| {
            RecordedCommandError::Refused(RecordedReadRefusal::InvalidCall(invalid))
        })?;
    let subject = subject_task(call, id);
    match answer {
        ContextAnswer::TaskCancelled(RecordedTaskRunCancel::Applied { applied_at, .. }) => {
            Ok(CommandApplied::Applied { applied_at })
        }
        ContextAnswer::TaskCancelled(RecordedTaskRunCancel::AlreadyCancelling { .. }) => {
            Ok(CommandApplied::AlreadyInTargetState)
        }
        ContextAnswer::TaskCancelled(RecordedTaskRunCancel::AlreadyEnded { outcome, ended_at }) => {
            Err(RecordedCommandError::RunAlreadyEnded(RunAlreadyEnded {
                end: crate::mirror::run_end_kind_of_core(outcome),
                ended_at,
                subject,
                detail: format!("task run {id} already ended"),
            }))
        }
        ContextAnswer::TaskCancelled(RecordedTaskRunCancel::RefusedTaskRunning) => {
            Err(RecordedCommandError::Command(
                TaskCancelRefusal::CancelRefusedTaskRunning(CancelRefusedTaskRunning {
                    subject,
                    detail: "task run is already running".to_owned(),
                }),
            ))
        }
        ContextAnswer::TaskCancelled(RecordedTaskRunCancel::TaskRunIsStepOfWorkflowRun {
            workflow_run_id,
        }) => Err(RecordedCommandError::Command(
            TaskCancelRefusal::TaskRunIsStepOfWorkflowRun(TaskRunIsStepOfWorkflowRun {
                workflow_run: WorkflowRunId::of_core(horsies_core::refusal::WorkflowRunId::new(
                    workflow_run_id,
                )),
                subject,
                detail: "task run is a step of a workflow run".to_owned(),
            }),
        )),
        ContextAnswer::TaskCancelled(RecordedTaskRunCancel::Absent) => Err(
            RecordedCommandError::Refused(RecordedReadRefusal::RunNotFound(RunNotFound {
                subject,
                detail: format!("task run {id} not found"),
            })),
        ),
        other => unexpected_answer(call, &other),
    }
}

pub(crate) async fn unblock<In, T, E>(
    inner: &DurableInner,
    run: &WorkflowRunRef<In, T, E>,
    quarantine: &QuarantineId,
    reason: &str,
) -> Result<CommandApplied, RecordedCommandError<UnblockRefusal>> {
    let call = CallName::UnblockWorkflowRun;
    let id = run.id().to_core().uuid();
    let target = run_location_wire(
        call,
        &inner.specs,
        id,
        run.workflow_name(),
        run.workflow_version(),
    )
    .map_err(|invalid| RecordedCommandError::Refused(RecordedReadRefusal::InvalidCall(invalid)))?;
    let wire = CommandCall {
        target,
        action: CommandActionWire::Unblock {
            quarantine: decimal_wire(call, "quarantine", quarantine.to_core().event_seq())
                .map_err(|invalid| {
                    RecordedCommandError::Refused(RecordedReadRefusal::InvalidCall(invalid))
                })?,
        },
        reason: crate::wire::text(call, "reason", reason).map_err(|invalid| {
            RecordedCommandError::Refused(RecordedReadRefusal::InvalidCall(invalid))
        })?,
    };
    let answer = inner
        .dispatch_named(call, WireContextCall::CommandWorkflowRun(wire))
        .await
        .map_err(|invalid| {
            RecordedCommandError::Refused(RecordedReadRefusal::InvalidCall(invalid))
        })?;
    let subject = subject_wf(call, id);
    match answer {
        ContextAnswer::Commanded(RecordedWorkflowCommand::Answered(ans)) => {
            Ok(command_applied_of_recorded(ans))
        }
        ContextAnswer::Commanded(RecordedWorkflowCommand::Absent(reason)) => Err(
            RecordedCommandError::Refused(absence_to_recorded_read(call, id, reason)),
        ),
        ContextAnswer::Commanded(RecordedWorkflowCommand::Refused(refusal)) => match refusal {
            CommandRefusal::RunAlreadyEnded { state, ended_at } => {
                Err(RecordedCommandError::RunAlreadyEnded(RunAlreadyEnded {
                    end: run_end_kind_of_core_wf_state(state),
                    ended_at,
                    subject,
                    detail: format!("workflow run {id} already ended"),
                }))
            }
            CommandRefusal::NotAllowedInState { state } => Err(RecordedCommandError::Command(
                UnblockRefusal::CommandNotAllowedInState(CommandNotAllowedInState {
                    state: RunStateCode::Workflow(wf_state_code_of(state)),
                    subject,
                    detail: format!("unblock not allowed in state {state:?}"),
                }),
            )),
            CommandRefusal::NotQuarantined { .. } => Err(RecordedCommandError::Command(
                UnblockRefusal::NotQuarantined(NotQuarantined {
                    subject,
                    detail: "workflow run is not quarantined".to_owned(),
                }),
            )),
            CommandRefusal::QuarantineNotCurrent { current } => Err(RecordedCommandError::Command(
                UnblockRefusal::QuarantineNotCurrent(QuarantineNotCurrent {
                    current: Some(QuarantineId::of_core_in(run.id(), current)),
                    subject,
                    detail: "quarantine id does not match current quarantine".to_owned(),
                }),
            )),
            CommandRefusal::CommandOnOwnRun => {
                Err(RecordedCommandError::CommandOnOwnRun(CommandOnOwnRun {
                    subject,
                    detail: "durable function cannot unblock its own run".to_owned(),
                }))
            }
            other => crate::link::defect(
                format!("{call:?}"),
                format!("unexpected unblock refusal {other:?}"),
            ),
        },
        other => unexpected_answer(call, &other),
    }
}

pub(crate) async fn request_end<In, T, E>(
    inner: &DurableInner,
    run: &WorkflowRunRef<In, T, E>,
    window: Duration,
    reason: &str,
) -> Result<EndRequestRecorded, RecordedCommandError<RequestEndRefusal>> {
    let call = CallName::RequestWorkflowEnd;
    let id = run.id().to_core().uuid();
    let target = run_location_wire(
        call,
        &inner.specs,
        id,
        run.workflow_name(),
        run.workflow_version(),
    )
    .map_err(|invalid| RecordedCommandError::Refused(RecordedReadRefusal::InvalidCall(invalid)))?;
    let window = duration_micros(call, "window", window).map_err(|invalid| {
        RecordedCommandError::Refused(RecordedReadRefusal::InvalidCall(invalid))
    })?;
    let wire = RequestEndCall {
        target,
        window,
        reason: crate::wire::text(call, "reason", reason).map_err(|invalid| {
            RecordedCommandError::Refused(RecordedReadRefusal::InvalidCall(invalid))
        })?,
    };
    let answer = inner
        .dispatch_named(call, WireContextCall::RequestEnd(wire))
        .await
        .map_err(|invalid| {
            RecordedCommandError::Refused(RecordedReadRefusal::InvalidCall(invalid))
        })?;
    let subject = subject_wf(call, id);
    match answer {
        ContextAnswer::EndRequested(RecordedEndRequest::Answered(ans)) => match ans {
            EndRequestAnswer::Recorded { window_ends_at }
            | EndRequestAnswer::AlreadyApplied { window_ends_at } => Ok(EndRequestRecorded {
                window_ends_at,
                earlier_request_kept: false,
            }),
            EndRequestAnswer::AlreadyRequested { window_ends_at } => Ok(EndRequestRecorded {
                window_ends_at,
                earlier_request_kept: true,
            }),
        },
        ContextAnswer::EndRequested(RecordedEndRequest::Absent(reason)) => Err(
            RecordedCommandError::Refused(absence_to_recorded_read(call, id, reason)),
        ),
        ContextAnswer::EndRequested(RecordedEndRequest::Refused(refusal)) => match refusal {
            CoreEndRequestRefusal::GraphRunRefusesEndRequest => Err(RecordedCommandError::Command(
                RequestEndRefusal::GraphRunRefusesEndRequest(GraphRunRefusesEndRequest {
                    subject,
                    detail: "graph runs refuse end requests".to_owned(),
                }),
            )),
            CoreEndRequestRefusal::NotAllowedInState { state } => {
                Err(RecordedCommandError::Command(
                    RequestEndRefusal::CommandNotAllowedInState(CommandNotAllowedInState {
                        state: RunStateCode::Workflow(wf_state_code_of(state)),
                        subject,
                        detail: format!("request_end not allowed in state {state:?}"),
                    }),
                ))
            }
            CoreEndRequestRefusal::RunAlreadyEnded { state, ended_at } => {
                Err(RecordedCommandError::RunAlreadyEnded(RunAlreadyEnded {
                    end: run_end_kind_of_core_wf_state(state),
                    ended_at,
                    subject,
                    detail: format!("workflow run {id} already ended"),
                }))
            }
            CoreEndRequestRefusal::CommandOnOwnRun => {
                Err(RecordedCommandError::CommandOnOwnRun(CommandOnOwnRun {
                    subject,
                    detail: "durable function cannot request_end on its own run".to_owned(),
                }))
            }
            other => crate::link::defect(
                format!("{call:?}"),
                format!("unexpected request_end refusal {other:?}"),
            ),
        },
        other => unexpected_answer(call, &other),
    }
}

pub(crate) async fn move_to_version<In, T, E>(
    inner: &DurableInner,
    run: &WorkflowRunRef<In, T, E>,
    version: u16,
    reason: &str,
) -> Result<VersionMoveRecorded, RecordedCommandError<VersionMoveRefusal>> {
    let call = CallName::MoveWorkflowToVersion;
    let id = run.id().to_core().uuid();
    let version_i16 = i16::try_from(version).map_err(|_| {
        RecordedCommandError::Refused(RecordedReadRefusal::InvalidCall(crate::wire::invalid_call(
            call,
            InvalidCallCode::CountOutOfRange,
            "version",
            format!("version {version} outside 1..=32,767"),
        )))
    })?;
    let target = run_location_wire(
        call,
        &inner.specs,
        id,
        run.workflow_name(),
        run.workflow_version(),
    )
    .map_err(|invalid| RecordedCommandError::Refused(RecordedReadRefusal::InvalidCall(invalid)))?;
    let wire = CommandCall {
        target,
        action: CommandActionWire::MoveToVersion {
            version: Small(version_i16),
        },
        reason: crate::wire::text(call, "reason", reason).map_err(|invalid| {
            RecordedCommandError::Refused(RecordedReadRefusal::InvalidCall(invalid))
        })?,
    };
    let answer = inner
        .dispatch_named(call, WireContextCall::CommandWorkflowRun(wire))
        .await
        .map_err(|invalid| {
            RecordedCommandError::Refused(RecordedReadRefusal::InvalidCall(invalid))
        })?;
    let subject = subject_wf(call, id);
    match answer {
        ContextAnswer::Commanded(RecordedWorkflowCommand::Answered(ans)) => match ans {
            CommandAnswer::VersionMoveRecorded { version, .. } => Ok(VersionMoveRecorded {
                version: crate::link::narrowed::<_, u16>("calls_durable.rs", version),
            }),
            CommandAnswer::AlreadyInTargetState { .. }
            | CommandAnswer::Applied { .. }
            | CommandAnswer::AlreadyApplied { .. } => Ok(VersionMoveRecorded { version }),
        },
        ContextAnswer::Commanded(RecordedWorkflowCommand::Absent(reason)) => Err(
            RecordedCommandError::Refused(absence_to_recorded_read(call, id, reason)),
        ),
        ContextAnswer::Commanded(RecordedWorkflowCommand::Refused(refusal)) => match refusal {
            CommandRefusal::RunAlreadyEnded { state, ended_at } => {
                Err(RecordedCommandError::RunAlreadyEnded(RunAlreadyEnded {
                    end: run_end_kind_of_core_wf_state(state),
                    ended_at,
                    subject,
                    detail: format!("workflow run {id} already ended"),
                }))
            }
            CommandRefusal::NotAllowedInState { state } => Err(RecordedCommandError::Command(
                VersionMoveRefusal::CommandNotAllowedInState(CommandNotAllowedInState {
                    state: RunStateCode::Workflow(wf_state_code_of(state)),
                    subject,
                    detail: format!("move_to_version not allowed in state {state:?}"),
                }),
            )),
            CommandRefusal::VersionMoveOfGraphRun => Err(RecordedCommandError::Command(
                VersionMoveRefusal::VersionMoveOfGraphRun(VersionMoveOfGraphRun {
                    subject,
                    detail: "graph runs cannot move between versions".to_owned(),
                }),
            )),
            CommandRefusal::VersionMoveChangesRunLimit { .. } => {
                Err(RecordedCommandError::Command(
                    VersionMoveRefusal::VersionMoveChangesRunLimit(VersionMoveChangesRunLimit {
                        subject,
                        detail: "target version changes run limit".to_owned(),
                    }),
                ))
            }
            CommandRefusal::VersionMoveDropsBufferedSignal { signal, .. } => Err(
                RecordedCommandError::Command(VersionMoveRefusal::VersionMoveDropsBufferedSignal(
                    VersionMoveDropsBufferedSignal {
                        signal,
                        subject,
                        detail: "target version drops buffered signal".to_owned(),
                    },
                )),
            ),
            CommandRefusal::CommandOnOwnRun => {
                Err(RecordedCommandError::CommandOnOwnRun(CommandOnOwnRun {
                    subject,
                    detail: "durable function cannot move_to_version on its own run".to_owned(),
                }))
            }
            other => crate::link::defect(
                format!("{call:?}"),
                format!("unexpected move_to_version refusal {other:?}"),
            ),
        },
        other => unexpected_answer(call, &other),
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Waits & ChangeOf
// ---------------------------------------------------------------------------------------------------------------------

pub(crate) fn decode_signal<P: Value, R>(signal: ReceivedSignal) -> SignalReceived<P, R> {
    let payload = match serde_json::from_slice::<P>(&signal.payload) {
        Ok(payload) => payload,
        Err(cause) => crate::link::defect(
            "signal".to_owned(),
            format!("received signal payload did not decode as expected type: {cause}"),
        ),
    };
    SignalReceived::of_core(payload, signal)
}

pub(crate) fn decode_end_request(requested: CoreEndRequested) -> EndRequested {
    EndRequested::of_core(requested)
}

pub(crate) fn wait_member_wire_of(
    call: CallName,
    specs: &CallSpecs,
    kind: &WaitMemberKind,
) -> Result<WaitMemberWire, InvalidCall> {
    match kind {
        WaitMemberKind::Signal { name, match_key } => Ok(WaitMemberWire::Signal {
            arrival: SignalArrivalWire::Declared {
                name: crate::wire::text(call, "signal", name)?,
                match_key: match_key_wire(call, match_key.clone())?,
            },
        }),
        WaitMemberKind::EndRequest => Ok(WaitMemberWire::Signal {
            arrival: SignalArrivalWire::EndRequest {},
        }),
        WaitMemberKind::ChangeTaskEnd { id, task_name } => Ok(WaitMemberWire::Change {
            member: ChangeOfWire::Observe {
                watched: WatchedFactWire::TaskRun {
                    run: task_location_wire(call, specs, *id, task_name)?,
                    fact: TaskFactWire::End {},
                },
                after: horsies_core::operations::wire::context::request_members::SeenTokenWire::NotSeenYet {},
            },
        }),
        WaitMemberKind::ChangeWorkflowEnd {
            id,
            workflow_name,
            workflow_version,
        } => Ok(WaitMemberWire::Change {
            member: ChangeOfWire::Observe {
                watched: WatchedFactWire::WorkflowRun {
                    run: run_location_wire(call, specs, *id, workflow_name, *workflow_version)?,
                    fact: WorkflowFactWire::End {},
                },
                after: horsies_core::operations::wire::context::request_members::SeenTokenWire::NotSeenYet {},
            },
        }),
        WaitMemberKind::ChangeWorkflowState {
            id,
            workflow_name,
            workflow_version,
            after_seq,
        } => Ok(WaitMemberWire::Change {
            member: ChangeOfWire::Observe {
                watched: WatchedFactWire::WorkflowRun {
                    run: run_location_wire(call, specs, *id, workflow_name, *workflow_version)?,
                    fact: WorkflowFactWire::State {},
                },
                after: match after_seq {
                    None => horsies_core::operations::wire::context::request_members::SeenTokenWire::NotSeenYet {},
                    Some(seq) => horsies_core::operations::wire::context::request_members::SeenTokenWire::StateChangeSeq {
                        seq: Int32(*seq),
                    },
                },
            },
        }),
        WaitMemberKind::ChangeTaskPublished {
            id,
            task_name,
            value_name,
            after_count,
        } => Ok(WaitMemberWire::Change {
            member: ChangeOfWire::Observe {
                watched: WatchedFactWire::TaskRun {
                    run: task_location_wire(call, specs, *id, task_name)?,
                    fact: TaskFactWire::PublishedValue {
                        task_name: crate::wire::text(call, "task", task_name)?,
                        value_name: crate::wire::text(call, "value", value_name)?,
                    },
                },
                after: match after_count {
                    None => horsies_core::operations::wire::context::request_members::SeenTokenWire::NotSeenYet {},
                    Some(count) => horsies_core::operations::wire::context::request_members::SeenTokenWire::PublishCount {
                        count: Int32(*count),
                    },
                },
            },
        }),
        WaitMemberKind::ChangeWorkflowPublished {
            id,
            workflow_name,
            workflow_version,
            value_name,
            after_count,
        } => Ok(WaitMemberWire::Change {
            member: ChangeOfWire::Observe {
                watched: WatchedFactWire::WorkflowRun {
                    run: run_location_wire(call, specs, *id, workflow_name, *workflow_version)?,
                    fact: WorkflowFactWire::PublishedValue {
                        workflow_name: crate::wire::text(call, "workflow", workflow_name)?,
                        value_name: crate::wire::text(call, "value", value_name)?,
                    },
                },
                after: match after_count {
                    None => horsies_core::operations::wire::context::request_members::SeenTokenWire::NotSeenYet {},
                    Some(count) => horsies_core::operations::wire::context::request_members::SeenTokenWire::PublishCount {
                        count: Int32(*count),
                    },
                },
            },
        }),
        WaitMemberKind::ChangeReply {
            receiver_id,
            receiver_retention,
            dedup_digest,
        } => Ok(WaitMemberWire::Change {
            member: ChangeOfWire::Reply {
                sent: SentSignalWire {
                    receiver: RunLocationWire {
                        workflow_run_id: *receiver_id,
                        retention: *receiver_retention,
                    },
                    dedup_digest: *dedup_digest,
                },
            },
        }),
    }
}

pub(crate) fn early_signal_wire_of(
    call: CallName,
    kind: &WaitMemberKind,
) -> Result<SignalArrivalWire, InvalidCall> {
    match kind {
        WaitMemberKind::Signal { name, match_key } => Ok(SignalArrivalWire::Declared {
            name: crate::wire::text(call, "signal", name)?,
            match_key: match_key_wire(call, match_key.clone())?,
        }),
        WaitMemberKind::EndRequest => Ok(SignalArrivalWire::EndRequest {}),
        _ => Err(crate::wire::invalid_call(
            call,
            InvalidCallCode::InputRefused,
            "early",
            "early member of wait_all_or_signal must be a signal or EndRequest arrival".to_owned(),
        )),
    }
}

pub(crate) async fn run_wait_first(
    inner: &DurableInner,
    members: Vec<WaitMemberWire>,
    until: Bound,
) -> WaitFirstAnswer {
    let call = CallName::Wait;
    let target = match bound_to_timer(call, "until", until) {
        Ok(target) => target,
        Err(invalid) => defect_on_invalid(call, invalid),
    };
    let wire = WaitFirstCall {
        members: EngineList(members),
        until: WaitUntilWire::Bound {
            target: timer_to_wire(target),
        },
    };
    let answer = match inner
        .dispatch_named(call, WireContextCall::WaitFirst(wire))
        .await
    {
        Ok(answer) => answer,
        Err(invalid) => defect_on_invalid(call, invalid),
    };
    match answer {
        ContextAnswer::WaitFirst(ans) => {
            if let WaitFirstAnswer::EndRequested { ref requested, .. } = ans {
                inner.record_end_run_cancelled(requested.end_run_cancelled());
            }
            ans
        }
        other => unexpected_answer(call, &other),
    }
}

pub(crate) async fn run_wait_all(
    inner: &DurableInner,
    members: Vec<WaitMemberWire>,
    early: Vec<SignalArrivalWire>,
    until: Option<Bound>,
) -> WaitAllAnswer {
    let call = CallName::Wait;
    let until_wire = match until {
        None => WaitUntilWire::NoTimeBound {},
        Some(bound) => match bound_to_timer(call, "until", bound) {
            Ok(target) => WaitUntilWire::Bound {
                target: timer_to_wire(target),
            },
            Err(invalid) => defect_on_invalid(call, invalid),
        },
    };
    let wire = WaitAllCall {
        members: EngineList(members),
        early: EngineList(early),
        until: until_wire,
    };
    let answer = match inner
        .dispatch_named(call, WireContextCall::WaitAll(wire))
        .await
    {
        Ok(answer) => answer,
        Err(invalid) => defect_on_invalid(call, invalid),
    };
    match answer {
        ContextAnswer::WaitAll(ans) => {
            if let WaitAllAnswer::EarlyEndRequest { ref requested, .. } = ans {
                inner.record_end_run_cancelled(requested.end_run_cancelled());
            }
            ans
        }
        other => unexpected_answer(call, &other),
    }
}

pub(crate) fn change_of_task_end<In, T, E>(
    run: &TaskRunRef<In, T, E>,
) -> WaitMember<Result<Result<T, StepError<E>>, ChangeOfEndError>> {
    let id = run.id().to_core().uuid();
    WaitMember::of_change(
        WaitMemberKind::ChangeTaskEnd {
            id,
            task_name: run.task_name().to_owned(),
        },
        id,
        0,
        None,
        run.codec().change_task_end,
    )
}

pub(crate) fn decode_change_task_end_typed<T: serde::de::DeserializeOwned, E: HorsiesError>(
    id: Uuid,
    _seen_before: i32,
    _token_error: Option<&TokenOfAnotherRun>,
    answer: ChangeAnswer,
    codec: &dyn CoreValueCodec,
) -> Result<Result<T, StepError<E>>, ChangeOfEndError> {
    decode_change_task_end_with(
        id,
        |b| serde_json::from_slice(b).map_err(|e| e.to_string()),
        |s| serde_json::from_str(s).map_err(|e| e.to_string()),
        answer,
        codec,
    )
}

pub(crate) fn decode_change_task_end_hook<
    T: serde::de::DeserializeOwned,
    E: Send + Sync + 'static,
>(
    id: Uuid,
    _seen_before: i32,
    _token_error: Option<&TokenOfAnotherRun>,
    answer: ChangeAnswer,
    codec: &dyn CoreValueCodec,
) -> Result<Result<T, StepError<E>>, ChangeOfEndError> {
    decode_change_task_end_with(
        id,
        |b| serde_json::from_slice(b).map_err(|e| e.to_string()),
        crate::error_codec::decode_any_error_str::<E>,
        answer,
        codec,
    )
}

pub(crate) fn decode_change_task_end_encoded(
    id: Uuid,
    _seen_before: i32,
    _token_error: Option<&TokenOfAnotherRun>,
    answer: ChangeAnswer,
    codec: &dyn CoreValueCodec,
) -> Result<Result<crate::runs::EncodedValue, StepError<crate::runs::EncodedError>>, ChangeOfEndError>
{
    let enc = RefCodec::encoded();
    decode_change_task_end_with(id, enc.value, enc.error, answer, codec)
}

fn decode_change_task_end_with<T, E>(
    id: Uuid,
    decode_value: fn(&[u8]) -> Result<T, String>,
    decode_error: fn(&str) -> Result<E, String>,
    answer: ChangeAnswer,
    codec: &dyn CoreValueCodec,
) -> Result<Result<T, StepError<E>>, ChangeOfEndError> {
    let call = CallName::Wait;
    match answer {
        ChangeAnswer::Refused(refusal) => Err(change_member_refusal_of(
            call,
            subject_task(call, id),
            refusal,
        )),
        ChangeAnswer::Observed(ObservedFact::TaskEnded {
            outcome,
            ended_at,
            cancel_cause,
            deadline_cause,
            failure,
            stored_result,
        }) => match outcome {
            TaskEndOutcome::Completed => {
                let stored = stored_result.unwrap_or_default();
                let ctx = CoreCodecContext {
                    root: CoreCodecRoot::TaskRun(horsies_core::refusal::TaskRunId::new(id)),
                    role: CoreCodecRole::Output,
                };
                let plain = decode_stored_bytes_plain(codec, &stored, &ctx, call)
                    .map_err(ChangeOfEndError::ValueErased)?;
                let value = decode_value(&plain).unwrap_or_else(|cause| {
                    crate::link::defect(
                        "ChangeOf::end".to_owned(),
                        format!("task output did not decode: {cause}"),
                    )
                });
                Ok(Ok(value))
            }
            TaskEndOutcome::Failed => {
                let Some(failure) = failure else {
                    crate::link::defect(
                        "ChangeOf::end".to_owned(),
                        "core contract broken: a failed task end carries no failure".to_owned(),
                    )
                };
                let horsies_core::host::TaskEndFailure {
                    failure,
                    stored_error_data,
                } = failure;
                if let Some(stored) = stored_error_data {
                    let ctx = CoreCodecContext {
                        root: CoreCodecRoot::TaskRun(horsies_core::refusal::TaskRunId::new(id)),
                        role: CoreCodecRole::ErrorData,
                    };
                    let plain = decode_stored_bytes_plain(codec, &stored, &ctx, call)
                        .map_err(ChangeOfEndError::ValueErased)?;
                    if let Ok(text) = std::str::from_utf8(&plain) {
                        if let Ok(declared) = decode_error(text) {
                            return Ok(Err(StepError::Failed(declared)));
                        }
                    }
                }
                Ok(Err(StepError::SystemFailure(SystemFailure {
                    code: decode_failure_code(&failure.code),
                    detail: failure_message_text(failure.message),
                    ended_at,
                })))
            }
            TaskEndOutcome::Cancelled | TaskEndOutcome::Expired => {
                match cancelled_end_of(
                    "ChangeOf::end",
                    Some(ended_at),
                    cancel_cause,
                    deadline_cause,
                ) {
                    CancelledEnd::Cancelled(cancelled) => Ok(Err(StepError::Cancelled(cancelled))),
                    CancelledEnd::DeadlinePassed(passed) => {
                        Ok(Err(StepError::DeadlinePassed(passed)))
                    }
                }
            }
        },
        other => crate::link::defect(
            "ChangeOf::end".to_owned(),
            format!("unexpected change answer for task end: {other:?}"),
        ),
    }
}

pub(crate) fn change_of_workflow_end<In, T, E>(
    run: &WorkflowRunRef<In, T, E>,
) -> WaitMember<Result<RunEnd<T, E>, ChangeOfEndError>> {
    let id = run.id().to_core().uuid();
    WaitMember::of_change(
        WaitMemberKind::ChangeWorkflowEnd {
            id,
            workflow_name: run.workflow_name().to_owned(),
            workflow_version: run.workflow_version(),
        },
        id,
        0,
        None,
        run.codec().change_workflow_end,
    )
}

pub(crate) fn decode_change_workflow_end_typed<T: serde::de::DeserializeOwned, E: HorsiesError>(
    id: Uuid,
    _seen_before: i32,
    _token_error: Option<&TokenOfAnotherRun>,
    answer: ChangeAnswer,
    codec: &dyn CoreValueCodec,
) -> Result<RunEnd<T, E>, ChangeOfEndError> {
    decode_change_workflow_end_with(
        id,
        |b| serde_json::from_slice(b).map_err(|e| e.to_string()),
        |s| serde_json::from_str(s).map_err(|e| e.to_string()),
        answer,
        codec,
    )
}

pub(crate) fn decode_change_workflow_end_hook<
    T: serde::de::DeserializeOwned,
    E: Send + Sync + 'static,
>(
    id: Uuid,
    _seen_before: i32,
    _token_error: Option<&TokenOfAnotherRun>,
    answer: ChangeAnswer,
    codec: &dyn CoreValueCodec,
) -> Result<RunEnd<T, E>, ChangeOfEndError> {
    decode_change_workflow_end_with(
        id,
        |b| serde_json::from_slice(b).map_err(|e| e.to_string()),
        crate::error_codec::decode_any_error_str::<E>,
        answer,
        codec,
    )
}

pub(crate) fn decode_change_workflow_end_encoded(
    id: Uuid,
    _seen_before: i32,
    _token_error: Option<&TokenOfAnotherRun>,
    answer: ChangeAnswer,
    codec: &dyn CoreValueCodec,
) -> Result<RunEnd<crate::runs::EncodedValue, crate::runs::EncodedError>, ChangeOfEndError> {
    let enc = RefCodec::encoded();
    decode_change_workflow_end_with(id, enc.value, enc.error, answer, codec)
}

fn decode_change_workflow_end_with<T, E>(
    id: Uuid,
    decode_value: fn(&[u8]) -> Result<T, String>,
    decode_error: fn(&str) -> Result<E, String>,
    answer: ChangeAnswer,
    codec: &dyn CoreValueCodec,
) -> Result<RunEnd<T, E>, ChangeOfEndError> {
    let call = CallName::Wait;
    match answer {
        ChangeAnswer::Refused(refusal) => Err(change_member_refusal_of(
            call,
            subject_wf(call, id),
            refusal,
        )),
        ChangeAnswer::Observed(ObservedFact::WorkflowEnded {
            state,
            ended_at,
            cancel_cause,
            deadline_cause,
            failure,
            stored_result,
            codec_root,
        }) => match state {
            CoreWorkflowRunState::Completed => {
                let stored = stored_result.unwrap_or_default();
                let ctx = CoreCodecContext {
                    root: CoreCodecRoot::WorkflowRun(horsies_core::refusal::WorkflowRunId::new(
                        codec_root,
                    )),
                    role: CoreCodecRole::Output,
                };
                let plain = decode_stored_bytes_plain(codec, &stored, &ctx, call)
                    .map_err(ChangeOfEndError::ValueErased)?;
                let value = decode_value(&plain).unwrap_or_else(|cause| {
                    crate::link::defect(
                        "ChangeOf::end".to_owned(),
                        format!("workflow output did not decode: {cause}"),
                    )
                });
                Ok(RunEnd::Completed(value))
            }
            CoreWorkflowRunState::Failed => {
                let stored = stored_result.unwrap_or_default();
                let ctx = CoreCodecContext {
                    root: CoreCodecRoot::WorkflowRun(horsies_core::refusal::WorkflowRunId::new(
                        codec_root,
                    )),
                    role: CoreCodecRole::ErrorData,
                };
                if let Ok(plain) = decode_stored_bytes_plain(codec, &stored, &ctx, call) {
                    if let Ok(text) = std::str::from_utf8(&plain) {
                        if let Ok(declared) = decode_error(text) {
                            return Ok(RunEnd::Failed(declared));
                        }
                    }
                }
                let Some(failure) = failure else {
                    crate::link::defect(
                        "ChangeOf::end".to_owned(),
                        "core contract broken: a failed workflow end carries no failure".to_owned(),
                    )
                };
                Ok(RunEnd::SystemFailure(SystemFailure {
                    code: decode_failure_code(&failure.code),
                    detail: failure_message_text(failure.message),
                    ended_at,
                }))
            }
            CoreWorkflowRunState::Cancelled | CoreWorkflowRunState::Expired => {
                match cancelled_end_of(
                    "ChangeOf::end",
                    Some(ended_at),
                    cancel_cause,
                    deadline_cause,
                ) {
                    CancelledEnd::Cancelled(cancelled) => Ok(RunEnd::Cancelled(cancelled)),
                    CancelledEnd::DeadlinePassed(passed) => Ok(RunEnd::DeadlinePassed(passed)),
                }
            }
            other => crate::link::defect(
                "ChangeOf::end".to_owned(),
                format!("non-ended workflow state {other:?} in WorkflowEnded"),
            ),
        },
        other => crate::link::defect(
            "ChangeOf::end".to_owned(),
            format!("unexpected change answer for workflow end: {other:?}"),
        ),
    }
}

pub(crate) fn change_of_published<V: Value>(
    kind: WaitMemberKind,
    target_id: Uuid,
    is_workflow: bool,
) -> WaitMember<Result<Seen<V>, ValueReadError<crate::context::ChangeOfStateError>>> {
    let decode = match is_workflow {
        true => decode_change_published_first_wf::<V>,
        false => decode_change_published_first_task::<V>,
    };
    WaitMember::of_change(kind, target_id, 0, None, decode)
}

fn decode_change_published_first_wf<V: Value>(
    target_id: Uuid,
    seen_before: i32,
    _token_error: Option<&TokenOfAnotherRun>,
    answer: ChangeAnswer,
    codec: &dyn CoreValueCodec,
) -> Result<Seen<V>, ValueReadError<crate::context::ChangeOfStateError>> {
    map_published_first_error(decode_change_published::<V>(
        target_id,
        true,
        seen_before,
        answer,
        codec,
    ))
}

fn decode_change_published_first_task<V: Value>(
    target_id: Uuid,
    seen_before: i32,
    _token_error: Option<&TokenOfAnotherRun>,
    answer: ChangeAnswer,
    codec: &dyn CoreValueCodec,
) -> Result<Seen<V>, ValueReadError<crate::context::ChangeOfStateError>> {
    map_published_first_error(decode_change_published::<V>(
        target_id,
        false,
        seen_before,
        answer,
        codec,
    ))
}

fn map_published_first_error<V>(
    result: Result<Seen<V>, ValueReadError<ChangeOfAfterError>>,
) -> Result<Seen<V>, ValueReadError<crate::context::ChangeOfStateError>> {
    result.map_err(|err| match err {
        ValueReadError::ValueErased(e) => ValueReadError::ValueErased(e),
        ValueReadError::Refused(ChangeOfAfterError::WaitTargetRunsInsideWakeUp(w)) => {
            ValueReadError::Refused(
                crate::context::ChangeOfStateError::WaitTargetRunsInsideWakeUp(w),
            )
        }
        ValueReadError::Refused(ChangeOfAfterError::Refused(r)) => {
            ValueReadError::Refused(crate::context::ChangeOfStateError::Refused(r))
        }
        ValueReadError::Refused(ChangeOfAfterError::TokenOfAnotherRun(_)) => crate::link::defect(
            "ChangeOf::published".to_owned(),
            "unbounded ChangeOf::published returned TokenOfAnotherRun".to_owned(),
        ),
    })
}

pub(crate) fn change_of_published_after<V: Value>(
    target_id: Uuid,
    is_workflow: bool,
    target_name: String,
    workflow_version: u16,
    value_name: &'static str,
    after: &ChangeToken,
) -> WaitMember<Result<Seen<V>, ValueReadError<ChangeOfAfterError>>> {
    let call = CallName::Wait;
    let parsed = CoreChangeToken::from_bytes(&after.to_core().0);
    let (seen_before, token_error) = match parsed {
        Ok(token) if token.workflow_run_id() == target_id => match token.seen() {
            ChangeSeen::Published { publish_count, .. } => (Some(publish_count), None),
            ChangeSeen::StateChangeSeq(_) => (
                None,
                Some(TokenOfAnotherRun {
                    subject: if is_workflow {
                        subject_wf(call, target_id)
                    } else {
                        subject_task(call, target_id)
                    },
                    detail: "change token is a state token, not a published-value token".to_owned(),
                }),
            ),
        },
        Ok(_) | Err(_) => (
            None,
            Some(TokenOfAnotherRun {
                subject: if is_workflow {
                    subject_wf(call, target_id)
                } else {
                    subject_task(call, target_id)
                },
                detail: "change token belongs to another run".to_owned(),
            }),
        ),
    };
    let kind = match is_workflow {
        true => WaitMemberKind::ChangeWorkflowPublished {
            id: target_id,
            workflow_name: target_name,
            workflow_version,
            value_name,
            after_count: seen_before,
        },
        false => WaitMemberKind::ChangeTaskPublished {
            id: target_id,
            task_name: target_name,
            value_name,
            after_count: seen_before,
        },
    };
    let decode = match is_workflow {
        true => decode_change_published_after_wf::<V>,
        false => decode_change_published_after_task::<V>,
    };
    WaitMember::of_change(
        kind,
        target_id,
        seen_before.unwrap_or(0),
        token_error,
        decode,
    )
}

fn decode_change_published_after_wf<V: Value>(
    target_id: Uuid,
    seen_before: i32,
    token_error: Option<&TokenOfAnotherRun>,
    answer: ChangeAnswer,
    codec: &dyn CoreValueCodec,
) -> Result<Seen<V>, ValueReadError<ChangeOfAfterError>> {
    if let Some(mismatch) = token_error {
        return Err(ValueReadError::Refused(
            ChangeOfAfterError::TokenOfAnotherRun(mismatch.clone()),
        ));
    }
    decode_change_published::<V>(target_id, true, seen_before, answer, codec)
}

fn decode_change_published_after_task<V: Value>(
    target_id: Uuid,
    seen_before: i32,
    token_error: Option<&TokenOfAnotherRun>,
    answer: ChangeAnswer,
    codec: &dyn CoreValueCodec,
) -> Result<Seen<V>, ValueReadError<ChangeOfAfterError>> {
    if let Some(mismatch) = token_error {
        return Err(ValueReadError::Refused(
            ChangeOfAfterError::TokenOfAnotherRun(mismatch.clone()),
        ));
    }
    decode_change_published::<V>(target_id, false, seen_before, answer, codec)
}

fn decode_change_published<V: Value>(
    target_id: Uuid,
    is_workflow: bool,
    seen_before: i32,
    answer: ChangeAnswer,
    codec: &dyn CoreValueCodec,
) -> Result<Seen<V>, ValueReadError<ChangeOfAfterError>> {
    let call = CallName::Wait;
    let subject = if is_workflow {
        subject_wf(call, target_id)
    } else {
        subject_task(call, target_id)
    };
    match answer {
        ChangeAnswer::Refused(refusal) => match refusal {
            ChangeMemberRefusal::RunNotFound => Err(ValueReadError::Refused(
                ChangeOfAfterError::Refused(RecordedReadRefusal::RunNotFound(RunNotFound {
                    subject,
                    detail: "target run not found".to_owned(),
                })),
            )),
            ChangeMemberRefusal::RunNotFoundMayStillCommit => {
                Err(ValueReadError::Refused(ChangeOfAfterError::Refused(
                    RecordedReadRefusal::RunNotFoundMayStillCommit(RunNotFoundMayStillCommit {
                        subject,
                        detail: "target run not found yet and may still commit".to_owned(),
                    }),
                )))
            }
            ChangeMemberRefusal::RunDroppedByRetention => {
                Err(ValueReadError::Refused(ChangeOfAfterError::Refused(
                    RecordedReadRefusal::RunDroppedByRetention(RunDroppedByRetention {
                        subject,
                        detail: "target run was dropped by retention".to_owned(),
                    }),
                )))
            }
            ChangeMemberRefusal::WaitTargetRunsInsideWakeUp => Err(ValueReadError::Refused(
                ChangeOfAfterError::WaitTargetRunsInsideWakeUp(WaitTargetRunsInsideWakeUp {
                    subject,
                    detail: "target task run runs inside a wake-up".to_owned(),
                }),
            )),
        },
        ChangeAnswer::Observed(ObservedFact::WorkflowPublished {
            publish_count,
            value_name_id,
            stored_value,
            codec_root,
            ..
        }) => {
            let ctx = CoreCodecContext {
                root: CoreCodecRoot::WorkflowRun(horsies_core::refusal::WorkflowRunId::new(
                    codec_root,
                )),
                role: CoreCodecRole::PublishedValue,
            };
            let plain = decode_stored_bytes_plain(codec, &stored_value, &ctx, call)
                .map_err(ValueReadError::ValueErased)?;
            let value = serde_json::from_slice::<V>(&plain).unwrap_or_else(|cause| {
                crate::link::defect(
                    "ChangeOf::published".to_owned(),
                    format!("published value did not decode: {cause}"),
                )
            });
            let token = ChangeToken::of_core(ChangeTokenText(
                CoreChangeToken::of_published(target_id, value_name_id, publish_count)
                    .to_bytes()
                    .to_vec(),
            ));
            let skipped = crate::link::narrowed::<_, u32>(
                "calls_durable.rs",
                publish_count.saturating_sub(seen_before).saturating_sub(1),
            );
            Ok(Seen {
                value,
                token,
                skipped,
            })
        }
        ChangeAnswer::Observed(ObservedFact::TaskPublished {
            publish_count,
            value_name_id,
            stored_value,
        }) => {
            let ctx = CoreCodecContext {
                root: CoreCodecRoot::TaskRun(horsies_core::refusal::TaskRunId::new(target_id)),
                role: CoreCodecRole::PublishedValue,
            };
            let plain = decode_stored_bytes_plain(codec, &stored_value, &ctx, call)
                .map_err(ValueReadError::ValueErased)?;
            let value = serde_json::from_slice::<V>(&plain).unwrap_or_else(|cause| {
                crate::link::defect(
                    "ChangeOf::published".to_owned(),
                    format!("published value did not decode: {cause}"),
                )
            });
            let token = ChangeToken::of_core(ChangeTokenText(
                CoreChangeToken::of_published(target_id, value_name_id, publish_count)
                    .to_bytes()
                    .to_vec(),
            ));
            let skipped = crate::link::narrowed::<_, u32>(
                "calls_durable.rs",
                publish_count.saturating_sub(seen_before).saturating_sub(1),
            );
            Ok(Seen {
                value,
                token,
                skipped,
            })
        }
        other => crate::link::defect(
            "ChangeOf::published".to_owned(),
            format!("unexpected change answer for published value: {other:?}"),
        ),
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Recorded reads and change waits of a state
// ---------------------------------------------------------------------------------------------------------------------

pub(crate) async fn state_task<In, T, E>(
    inner: &DurableInner,
    run: &TaskRunRef<In, T, E>,
) -> Result<crate::runs::TaskRunState, RecordedReadRefusal> {
    let call = CallName::State;
    let id = run.id().to_core().uuid();
    let target = task_location_wire(call, &inner.specs, id, run.task_name())
        .map_err(RecordedReadRefusal::InvalidCall)?;
    let wire = ReadOtherRunCall {
        target: ReadTargetWire::TaskRun {
            run: target,
            task_name: crate::wire::text(call, "task", run.task_name())
                .map_err(RecordedReadRefusal::InvalidCall)?,
        },
        what: ReadWhatWire::State {},
    };
    let answer = inner
        .dispatch_named(call, WireContextCall::ReadOtherRun(wire))
        .await
        .map_err(RecordedReadRefusal::InvalidCall)?;
    match answer {
        ContextAnswer::Read(RecordedRead::TaskState { state }) => {
            Ok(crate::calls::task_run_state_of(&state))
        }
        ContextAnswer::Read(RecordedRead::Refused(refusal)) => Err(read_refusal_of_core(
            call,
            NameKind::Task,
            subject_task(call, id),
            refusal,
        )),
        other => unexpected_answer(call, &other),
    }
}

pub(crate) async fn state_workflow<In, T, E>(
    inner: &DurableInner,
    run: &WorkflowRunRef<In, T, E>,
) -> Result<crate::runs::WorkflowRunState, RecordedReadRefusal> {
    let call = CallName::State;
    let id = run.id().to_core().uuid();
    let target = run_location_wire(
        call,
        &inner.specs,
        id,
        run.workflow_name(),
        run.workflow_version(),
    )
    .map_err(RecordedReadRefusal::InvalidCall)?;
    let wire = ReadOtherRunCall {
        target: ReadTargetWire::WorkflowRun {
            run: target,
            workflow_name: crate::wire::text(call, "workflow", run.workflow_name())
                .map_err(RecordedReadRefusal::InvalidCall)?,
        },
        what: ReadWhatWire::State {},
    };
    let answer = inner
        .dispatch_named(call, WireContextCall::ReadOtherRun(wire))
        .await
        .map_err(RecordedReadRefusal::InvalidCall)?;
    match answer {
        ContextAnswer::Read(RecordedRead::WorkflowState { state }) => {
            Ok(crate::calls_workflow::state_of(&state))
        }
        ContextAnswer::Read(RecordedRead::Refused(refusal)) => Err(read_refusal_of_core(
            call,
            NameKind::Workflow,
            subject_wf(call, id),
            refusal,
        )),
        other => unexpected_answer(call, &other),
    }
}

fn change_of_workflow_state_member<In, T, E, A>(
    run: &WorkflowRunRef<In, T, E>,
    after_seq: Option<i32>,
    token_error: Option<TokenOfAnotherRun>,
    decode: crate::context::ChangeDecodeFn<A>,
) -> WaitMember<A> {
    let id = run.id().to_core().uuid();
    WaitMember::of_change(
        WaitMemberKind::ChangeWorkflowState {
            id,
            workflow_name: run.workflow_name().to_owned(),
            workflow_version: run.workflow_version(),
            after_seq,
        },
        id,
        after_seq.unwrap_or(0),
        token_error,
        decode,
    )
}

pub(crate) fn change_of_workflow_state<In, T, E>(
    run: &WorkflowRunRef<In, T, E>,
) -> WaitMember<Result<Seen<crate::runs::WorkflowRunState>, crate::context::ChangeOfStateError>> {
    change_of_workflow_state_member(run, None, None, decode_change_state_first)
}

pub(crate) fn change_of_workflow_state_after<In, T, E>(
    run: &WorkflowRunRef<In, T, E>,
    after: &ChangeToken,
) -> WaitMember<Result<Seen<crate::runs::WorkflowRunState>, ChangeOfAfterError>> {
    let call = CallName::Wait;
    let id = run.id().to_core().uuid();
    let token_error = |detail: &str| TokenOfAnotherRun {
        subject: subject_wf(call, id),
        detail: detail.to_owned(),
    };
    let (after_seq, mismatch) = match CoreChangeToken::from_bytes(&after.to_core().0) {
        Ok(token) if token.workflow_run_id() == id => match token.seen() {
            ChangeSeen::StateChangeSeq(seq) => (Some(seq), None),
            ChangeSeen::Published { .. } => (
                None,
                Some(token_error(
                    "change token is a published-value token, not a state token",
                )),
            ),
        },
        Ok(_) | Err(_) => (
            None,
            Some(token_error("change token belongs to another run")),
        ),
    };
    change_of_workflow_state_member(run, after_seq, mismatch, decode_change_state_after)
}

fn decode_change_state_first(
    target_id: Uuid,
    seen_before: i32,
    _token_error: Option<&TokenOfAnotherRun>,
    answer: ChangeAnswer,
    _codec: &dyn CoreValueCodec,
) -> Result<Seen<crate::runs::WorkflowRunState>, crate::context::ChangeOfStateError> {
    decode_change_state(target_id, seen_before, answer).map_err(|error| match error {
        ChangeOfAfterError::WaitTargetRunsInsideWakeUp(refused) => {
            crate::context::ChangeOfStateError::WaitTargetRunsInsideWakeUp(refused)
        }
        ChangeOfAfterError::Refused(refused) => {
            crate::context::ChangeOfStateError::Refused(refused)
        }
        ChangeOfAfterError::TokenOfAnotherRun(_) => crate::link::defect(
            "ChangeOf::state".to_owned(),
            "unbounded ChangeOf::state returned TokenOfAnotherRun".to_owned(),
        ),
    })
}

fn decode_change_state_after(
    target_id: Uuid,
    seen_before: i32,
    token_error: Option<&TokenOfAnotherRun>,
    answer: ChangeAnswer,
    _codec: &dyn CoreValueCodec,
) -> Result<Seen<crate::runs::WorkflowRunState>, ChangeOfAfterError> {
    if let Some(mismatch) = token_error {
        return Err(ChangeOfAfterError::TokenOfAnotherRun(mismatch.clone()));
    }
    decode_change_state(target_id, seen_before, answer)
}

/// The state answer of a change wait. `seen_before` is the `state_change_seq` of the token, or 0 for a wait with no
/// token (a stored `state_change_seq` is at least 1).
fn decode_change_state(
    target_id: Uuid,
    seen_before: i32,
    answer: ChangeAnswer,
) -> Result<Seen<crate::runs::WorkflowRunState>, ChangeOfAfterError> {
    let call = CallName::Wait;
    match answer {
        ChangeAnswer::Refused(refusal) => Err(
            match change_refusal_parts(call, subject_wf(call, target_id), refusal) {
                Ok(read) => ChangeOfAfterError::Refused(read),
                Err(inside) => ChangeOfAfterError::WaitTargetRunsInsideWakeUp(inside),
            },
        ),
        ChangeAnswer::Observed(ObservedFact::WorkflowState {
            state,
            state_change_seq,
        }) => {
            let skipped = match seen_before {
                0 => 0,
                seen => state_change_seq.saturating_sub(seen).saturating_sub(1),
            };
            Ok(Seen {
                value: crate::calls_workflow::state_of(&state),
                token: ChangeToken::of_core(ChangeTokenText(
                    CoreChangeToken::of_state_change_seq(target_id, state_change_seq)
                        .to_bytes()
                        .to_vec(),
                )),
                skipped: crate::link::narrowed::<_, u32>("calls_durable.rs", skipped),
            })
        }
        other => crate::link::defect(
            "ChangeOf::state".to_owned(),
            format!("unexpected change answer for a state: {other:?}"),
        ),
    }
}

/// The refusal of a change member as the refusal of a read, or as a target that runs inside a wake-up.
fn change_refusal_parts(
    call: CallName,
    subject: RefusalSubject,
    refusal: ChangeMemberRefusal,
) -> Result<RecordedReadRefusal, WaitTargetRunsInsideWakeUp> {
    match change_member_refusal_of(call, subject, refusal) {
        ChangeOfEndError::Refused(read) => Ok(read),
        ChangeOfEndError::WaitTargetRunsInsideWakeUp(inside) => Err(inside),
        ChangeOfEndError::RunEndedValueTooLarge(_) | ChangeOfEndError::ValueErased(_) => {
            crate::link::defect(
                format!("{call:?}"),
                "a change member refusal mapped to a value refusal".to_owned(),
            )
        }
    }
}

pub(crate) fn change_of_reply<R: Value>(
    sent: &SignalSent<R>,
) -> WaitMember<Result<R, ChangeOfReplyError>> {
    let sent_ref = sent.sent_ref();
    let receiver_id = sent_ref.receiver.workflow_run_id;
    WaitMember::of_change(
        WaitMemberKind::ChangeReply {
            receiver_id,
            receiver_retention: sent.receiver_retention(),
            dedup_digest: sent_ref.dedup_digest,
        },
        receiver_id,
        0,
        None,
        decode_change_reply::<R>,
    )
}

fn decode_change_reply<R: Value>(
    receiver_id: Uuid,
    _seen_before: i32,
    _token_error: Option<&TokenOfAnotherRun>,
    answer: ChangeAnswer,
    codec: &dyn CoreValueCodec,
) -> Result<R, ChangeOfReplyError> {
    let call = CallName::Wait;
    match answer {
        ChangeAnswer::Replied {
            stored_value,
            codec_root,
        } => {
            let ctx = CoreCodecContext {
                root: CoreCodecRoot::WorkflowRun(horsies_core::refusal::WorkflowRunId::new(
                    codec_root,
                )),
                role: CoreCodecRole::Reply,
            };
            let plain = decode_stored_bytes_plain(codec, &stored_value, &ctx, call)
                .map_err(ChangeOfReplyError::ValueErased)?;
            let value = serde_json::from_slice::<R>(&plain).unwrap_or_else(|cause| {
                crate::link::defect(
                    "ChangeOf::reply".to_owned(),
                    format!("signal reply did not decode: {cause}"),
                )
            });
            Ok(value)
        }
        ChangeAnswer::ReplyNotComing {
            cause,
            receiver_end,
        } => Err(ChangeOfReplyError::ReplyNotComing(ReplyNotComing {
            cause: match cause {
                CoreReplyNotComingCause::SignalNotConsumed => {
                    ReplyNotComingCause::SignalNotConsumed
                }
                CoreReplyNotComingCause::ConsumedWithNoReply => {
                    ReplyNotComingCause::ConsumedWithNoReply
                }
            },
            receiver_end: run_end_kind_of_core_wf_state(receiver_end),
        })),
        ChangeAnswer::ReplySignalNotFound
        | ChangeAnswer::Refused(ChangeMemberRefusal::RunDroppedByRetention) => Err(
            ChangeOfReplyError::RunDroppedByRetention(RunDroppedByRetention {
                subject: subject_wf(call, receiver_id),
                detail: "receiver run was dropped by retention".to_owned(),
            }),
        ),
        other => crate::link::defect(
            "ChangeOf::reply".to_owned(),
            format!("unexpected change answer for reply: {other:?}"),
        ),
    }
}

pub(crate) fn decode_wait_first_member<A>(
    decoder: &WaitMemberDecoder<A>,
    answer: WaitFirstAnswer,
    codec: &dyn CoreValueCodec,
) -> A {
    match (decoder, answer) {
        (WaitMemberDecoder::Signal(f), WaitFirstAnswer::SignalReceived { signal, .. }) => f(signal),
        (WaitMemberDecoder::EndRequest(f), WaitFirstAnswer::EndRequested { requested, .. }) => {
            f(requested)
        }
        (
            WaitMemberDecoder::Change {
                target_id,
                seen_before,
                token_error,
                decode,
            },
            WaitFirstAnswer::Changed { answer, .. },
        ) => decode(
            *target_id,
            *seen_before,
            token_error.as_ref(),
            answer,
            codec,
        ),
        (_, other) => crate::link::defect(
            "wait_first".to_owned(),
            format!("wait_first answer did not match member kind: {other:?}"),
        ),
    }
}

pub(crate) fn decode_wait_all_member<A>(
    decoder: &WaitMemberDecoder<A>,
    answer: WaitAllMemberAnswer,
    codec: &dyn CoreValueCodec,
) -> A {
    match (decoder, answer) {
        (
            WaitMemberDecoder::Change {
                target_id,
                seen_before,
                token_error,
                decode,
            },
            WaitAllMemberAnswer::Change(ans),
        ) => decode(*target_id, *seen_before, token_error.as_ref(), ans, codec),
        (_, other) => crate::link::defect(
            "wait_all".to_owned(),
            format!("wait_all member answer did not match member kind: {other:?}"),
        ),
    }
}

pub(crate) fn decode_early_member<S>(
    decoder: &WaitMemberDecoder<S>,
    answer: WaitAllAnswer,
) -> Result<S, TimeReached> {
    match (decoder, answer) {
        (WaitMemberDecoder::Signal(f), WaitAllAnswer::EarlySignal { signal, .. }) => Ok(f(signal)),
        (WaitMemberDecoder::EndRequest(f), WaitAllAnswer::EarlyEndRequest { requested, .. }) => {
            Ok(f(requested))
        }
        (_, WaitAllAnswer::TimeReached { reached_at }) => Err(TimeReached { reached_at }),
        (_, other) => crate::link::defect(
            "wait_all_or_signal".to_owned(),
            format!("unexpected early answer: {other:?}"),
        ),
    }
}

pub(crate) fn pending_handle_wire<A>(pending: &Pending<A>) -> WaitMemberWire {
    WaitMemberWire::Step {
        handle: HandleWire::from(pending.core_handle()),
    }
}

#[cfg(test)]
mod ended_fact_tests {
    use chrono::TimeZone;
    use horsies_core::catalog::{
        CancelCause as CoreCancelCause, DeadlineCause as CoreDeadlineCause,
    };
    use horsies_core::values::NoValueCodec;

    use super::*;
    use crate::definitions::NoError;
    use crate::results::HorsiesDefect;
    use crate::runs::{CancelCause, DeadlineCause};

    fn ended_at() -> DateTime<Utc> {
        Utc.timestamp_opt(1_800_000_000, 0)
            .single()
            .expect("a valid instant")
    }

    fn failed(
        code: &str,
        ended_at: Option<DateTime<Utc>>,
        deadline_cause: Option<CoreDeadlineCause>,
    ) -> DurableStepOutcome {
        DurableStepOutcome::Failed {
            error_code: code.to_owned(),
            error_message: None,
            error_data: None,
            ended_at,
            deadline_cause,
        }
    }

    fn task_step(outcome: DurableStepOutcome) -> Result<i64, StepError<NoError>> {
        decode_task_step_outcome::<i64, NoError>(outcome)
    }

    fn defect_of<A>(run: impl FnOnce() -> A + std::panic::UnwindSafe) -> HorsiesDefect {
        match std::panic::catch_unwind(run) {
            Ok(_) => panic!("the call returned; it must raise a defect"),
            Err(payload) => match payload.downcast::<HorsiesDefect>() {
                Ok(defect) => *defect,
                Err(_) => panic!("the panic is not a HorsiesDefect"),
            },
        }
    }

    #[test]
    fn a_failed_step_with_a_deadline_cause_is_a_passed_deadline_with_its_ended_at() {
        let outcome = failed(
            "WORKFLOW_RUN_DEADLINE_PASSED",
            Some(ended_at()),
            Some(CoreDeadlineCause::WorkflowRunDeadlinePassed),
        );
        match task_step(outcome) {
            Err(StepError::DeadlinePassed(passed)) => {
                assert_eq!(passed.cause, DeadlineCause::WorkflowRunDeadlinePassed);
                assert_eq!(passed.ended_at, ended_at());
            }
            other => panic!("expected DeadlinePassed, got {other:?}"),
        }
    }

    #[test]
    fn a_failed_step_with_a_cancel_code_is_a_cancel_with_its_ended_at() {
        let outcome = failed("STOPPED_BY_WORKFLOW_CODE", Some(ended_at()), None);
        match task_step(outcome) {
            Err(StepError::Cancelled(cancelled)) => {
                assert_eq!(cancelled.cause, CancelCause::StoppedByWorkflowCode);
                assert_eq!(cancelled.ended_at, ended_at());
            }
            other => panic!("expected Cancelled, got {other:?}"),
        }
    }

    #[test]
    fn a_failed_step_with_a_system_code_is_a_system_failure_with_its_ended_at() {
        match task_step(failed("TASK_TIMEOUT", Some(ended_at()), None)) {
            Err(StepError::SystemFailure(failure)) => assert_eq!(failure.ended_at, ended_at()),
            other => panic!("expected SystemFailure, got {other:?}"),
        }
    }

    #[test]
    fn a_failed_step_without_ended_at_is_a_defect_that_names_the_fact() {
        let defect = defect_of(|| task_step(failed("TASK_TIMEOUT", None, None)));
        assert_eq!(defect.subject, "step outcome");
        assert!(defect.cause.contains("no ended_at"), "{}", defect.cause);
    }

    #[test]
    fn a_cancelled_step_with_a_cancel_cause_is_a_cancel() {
        let outcome = DurableStepOutcome::Cancelled {
            ended_at: Some(ended_at()),
            cancel_cause: Some(CoreCancelCause::CancelledByWorkflowEnding),
            deadline_cause: None,
        };
        match task_step(outcome) {
            Err(StepError::Cancelled(cancelled)) => {
                assert_eq!(cancelled.cause, CancelCause::CancelledByWorkflowEnding);
                assert_eq!(cancelled.ended_at, ended_at());
            }
            other => panic!("expected Cancelled, got {other:?}"),
        }
    }

    #[test]
    fn a_cancelled_step_with_a_deadline_cause_is_a_passed_deadline() {
        let outcome = DurableStepOutcome::Cancelled {
            ended_at: Some(ended_at()),
            cancel_cause: None,
            deadline_cause: Some(CoreDeadlineCause::DeadlinePassedBeforeAttempt),
        };
        match task_step(outcome) {
            Err(StepError::DeadlinePassed(passed)) => {
                assert_eq!(passed.cause, DeadlineCause::DeadlinePassedBeforeAttempt);
            }
            other => panic!("expected DeadlinePassed, got {other:?}"),
        }
    }

    #[test]
    fn a_cancelled_step_with_no_cause_is_a_defect() {
        let outcome = DurableStepOutcome::Cancelled {
            ended_at: Some(ended_at()),
            cancel_cause: None,
            deadline_cause: None,
        };
        let defect = defect_of(|| task_step(outcome));
        assert!(defect.cause.contains("no cancel cause"), "{}", defect.cause);
    }

    #[test]
    fn a_cancelled_child_is_a_cancelled_run_end() {
        let outcome = DurableStepOutcome::Cancelled {
            ended_at: Some(ended_at()),
            cancel_cause: Some(CoreCancelCause::CancelledByParent),
            deadline_cause: None,
        };
        match decode_child_step_outcome::<i64, NoError>(outcome) {
            RunEnd::Cancelled(cancelled) => {
                assert_eq!(cancelled.cause, CancelCause::CancelledByParent);
            }
            other => panic!("expected Cancelled, got {other:?}"),
        }
    }

    #[test]
    fn a_child_end_join_not_met_carries_its_ended_at() {
        let outcome = failed("END_JOIN_NOT_MET", Some(ended_at()), None);
        match decode_child_step_outcome::<i64, NoError>(outcome) {
            RunEnd::EndJoinNotMet(not_met) => assert_eq!(not_met.ended_at, ended_at()),
            other => panic!("expected EndJoinNotMet, got {other:?}"),
        }
    }

    #[test]
    fn a_released_child_step_answers_its_child_run_and_its_release_time() {
        let child = Uuid::from_u128(77);
        let outcome = DurableStepOutcome::Released {
            child,
            released_at: ended_at(),
        };
        match decode_child_step_outcome::<i64, NoError>(outcome) {
            RunEnd::ChildStepReleased {
                child: released,
                released_at,
            } => {
                assert_eq!(released.to_core().uuid(), child);
                assert_eq!(released_at, ended_at());
            }
            other => panic!("expected ChildStepReleased, got {other:?}"),
        }
    }

    fn task_end_answer(
        outcome: TaskEndOutcome,
        cancel_cause: Option<CoreCancelCause>,
        deadline_cause: Option<CoreDeadlineCause>,
    ) -> ChangeAnswer {
        ChangeAnswer::Observed(ObservedFact::TaskEnded {
            outcome,
            ended_at: ended_at(),
            cancel_cause,
            deadline_cause,
            failure: None,
            stored_result: None,
        })
    }

    fn change_of_task_end(
        answer: ChangeAnswer,
    ) -> Result<Result<i64, StepError<NoError>>, ChangeOfEndError> {
        decode_change_task_end_typed::<i64, NoError>(Uuid::nil(), 0, None, answer, &NoValueCodec)
    }

    fn failed_task_end_answer(failure: horsies_core::host::EndFailure) -> ChangeAnswer {
        failed_task_end_answer_with_data(failure, None)
    }

    fn failed_task_end_answer_with_data(
        failure: horsies_core::host::EndFailure,
        stored_error_data: Option<Vec<u8>>,
    ) -> ChangeAnswer {
        ChangeAnswer::Observed(ObservedFact::TaskEnded {
            outcome: TaskEndOutcome::Failed,
            ended_at: ended_at(),
            cancel_cause: None,
            deadline_cause: None,
            failure: Some(horsies_core::host::TaskEndFailure {
                failure,
                stored_error_data,
            }),
            stored_result: None,
        })
    }

    #[test]
    fn a_change_of_a_failed_task_end_with_error_data_gives_the_declared_error() {
        let mut stored = vec![0x00];
        stored.extend_from_slice(br#"{"reason":"declined"}"#);
        let answer = failed_task_end_answer_with_data(
            horsies_core::host::EndFailure {
                code: "MY_ERROR".to_owned(),
                message: FailureMessage::NotGiven,
            },
            Some(stored),
        );
        let decoded = decode_change_task_end_encoded(Uuid::nil(), 0, None, answer, &NoValueCodec);
        assert!(
            matches!(decoded, Ok(Err(StepError::Failed(_)))),
            "a declared error with its data: {decoded:?}"
        );
    }

    #[test]
    fn a_change_of_a_failed_task_end_gives_its_code_and_its_given_message() {
        let answer = failed_task_end_answer(horsies_core::host::EndFailure {
            code: "TASK_TIMEOUT".to_owned(),
            message: FailureMessage::Given("timed out".to_owned()),
        });
        match change_of_task_end(answer) {
            Ok(Err(StepError::SystemFailure(failure))) => {
                assert_eq!(failure.code, FailureCode::BuiltIn(BuiltInCode::TaskTimeout));
                assert_eq!(failure.detail, "timed out");
                assert_eq!(failure.ended_at, ended_at());
            }
            other => panic!("expected SystemFailure, got {other:?}"),
        }
    }

    #[test]
    fn a_change_of_a_failed_task_end_without_a_message_gives_the_empty_public_detail() {
        let answer = failed_task_end_answer(horsies_core::host::EndFailure {
            code: "TASK_TIMEOUT".to_owned(),
            message: FailureMessage::NotGiven,
        });
        match change_of_task_end(answer) {
            Ok(Err(StepError::SystemFailure(failure))) => assert_eq!(failure.detail, ""),
            other => panic!("expected SystemFailure, got {other:?}"),
        }
    }

    #[test]
    fn a_change_of_a_cancelled_task_end_gives_the_cancel_cause_and_ended_at() {
        let answer = task_end_answer(
            TaskEndOutcome::Cancelled,
            Some(CoreCancelCause::TaskRunCancelledByOperator),
            None,
        );
        match change_of_task_end(answer) {
            Ok(Err(StepError::Cancelled(cancelled))) => {
                assert_eq!(cancelled.cause, CancelCause::TaskRunCancelledByOperator);
                assert_eq!(cancelled.ended_at, ended_at());
            }
            other => panic!("expected Cancelled, got {other:?}"),
        }
    }

    #[test]
    fn a_change_of_an_expired_task_end_gives_the_deadline_cause_and_ended_at() {
        let answer = task_end_answer(
            TaskEndOutcome::Expired,
            None,
            Some(CoreDeadlineCause::DeadlinePassedWhileQueuePaused),
        );
        match change_of_task_end(answer) {
            Ok(Err(StepError::DeadlinePassed(passed))) => {
                assert_eq!(passed.cause, DeadlineCause::DeadlinePassedWhileQueuePaused);
                assert_eq!(passed.ended_at, ended_at());
            }
            other => panic!("expected DeadlinePassed, got {other:?}"),
        }
    }

    #[test]
    fn a_change_of_a_failed_task_end_gives_the_ended_at() {
        let answer = failed_task_end_answer(horsies_core::host::EndFailure {
            code: "TASK_TIMEOUT".to_owned(),
            message: FailureMessage::NotGiven,
        });
        match change_of_task_end(answer) {
            Ok(Err(StepError::SystemFailure(failure))) => {
                assert_eq!(failure.ended_at, ended_at());
            }
            other => panic!("expected SystemFailure, got {other:?}"),
        }
    }
}
