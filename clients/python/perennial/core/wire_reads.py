"""Wire encoders and decoders for reads, waits, commands, schedules, queues, limits, feed, and ops."""
# pyright: reportPrivateUsage=false

from __future__ import annotations

import uuid
from collections.abc import Callable, Mapping
from datetime import datetime, timedelta, timezone
from enum import Enum
from typing import TYPE_CHECKING, Any, Final, Literal, Never, assert_never, cast
from zoneinfo import ZoneInfo

from perennial._class_markers import signal_name_of
from perennial._catalog import wire_context as wc
from perennial._catalog import wire_ops as wo
from perennial._catalog.catalog import (
    ChildProcessExitKind,
    ExecutionKind,
    LimitPlace,
    TaskRunStateCode,
    WhenFull,
    WorkflowCommand,
    WorkflowRunStateCode,
)
from perennial._outcomes import (
    InputReadOutcome,
    PublishedReadOutcome,
    PublishedWaitOutcome,
    LiveCheckOutcome,
    OutboxInstallOutcome,
    ReplayTestOutcome,
    StateReadOutcome,
    AttemptsReadOutcome,
    DurableStepsReadOutcome,
    DurableStepReadOutcome,
    EndHooksReadOutcome,
    HistoryReadOutcome,
    ChangeWaitOutcome,
    OutputWaitOutcome,
    ReplyWaitOutcome,
    RequestEndOutcome,
    VersionMoveOutcome,
    ScheduleCreateOutcome,
    ScheduleFireOutcome,
    ScheduleReadOutcome,
    ScheduleFiresReadOutcome,
    QueueReadOutcome,
    TaskStateReadOutcome,
    LimitSetMaxOpenOutcome,
    LimitReadOutcome,
    LimitRunsReadOutcome,
    FeedRegisterOutcome,
    FeedUnregisterOutcome,
    FeedReadOutcome,
    FeedPositionOutcome,
    ListRunsOutcome,
    HealthOutcome,
    RegisteredWorkflowOutcome,
    DatabaseTimeOutcome,
    WorkflowRunReadOutcome,
    Err,
    Ok,
    AlreadyFired,
    AlreadyInTargetState,
    Applied,
    Completed,
    EarlierEndRequestKept,
    EndRequestRecorded,
    FeedEmpty,
    FeedWindow,
    Fired,
    Found,
    LiveCheckReport,
    LiveCheckPassed,
    OutboxAlreadyCurrent,
    OutboxInstalled,
    OutboxNotInstalled,
    MaxOpenChanged,
    NoChangeYet,
    NoMoreValues,
    NoNewValueYet,
    NoOutputYet,
    MaybeApplied,
    NotChecked,
    NotCompleted,
    NotApplied,
    NotPublishedYet,
    Published,
    NotRead,
    NotTested,
    OutputCut,
    OutputDone,
    OutputRead,
    ReaderAlreadyAbsent,
    ReaderAlreadyRegistered,
    ReaderRegistered,
    ReaderRemoved,
    Replied,
    ReplayClean,
    ReplayFoundProblems,
    ReplayIncomplete,
    ReplyNotComing,
    ScheduleAlreadyCreated,
    ScheduleCreated,
    ScheduleNameTaken,
    Seen,
    StillOpen,
    SubjectNotEnded,
    VersionMoveRecorded,
)
from perennial._reasons import (
    BuiltInCode,
    CallName,
    CancelCause,
    ChildStepKeptRunning,
    DeployCode,
    DeployError,
    DeadlineCause,
    PerennialDefect,
    InvalidCall,
    InvalidCallCode,
    NodeSkipped,
    QuarantineReason,
    ReasonSubject,
    TransientError,
    ValueErased,
    WorkflowFailureCause,
)
from perennial._runs import (
    AnyRunRef,
    AnyWorkflowRunRef,
    DatabaseStepRun,
    InlineStepRun,
    OnQueue,
    PauseReason,
    RunEndKind,
    RunEnded,
    TaskRunOpen,
    TaskRunQueue,
    TaskRunState,
    TaskRunSummary,
    WorkflowRunOpen,
    WorkflowRunPaused,
    WorkflowRunQuarantined,
    WorkflowRunQuarantinedWhilePaused,
    WorkflowRunState,
    WorkflowRunSummary,
    AttemptCancelled,
    DurableRunRef,
    GraphRunRef,
    AttemptCompleted,
    AttemptEndedByEngine,
    AttemptEnded,
    AttemptFacts,
    AttemptOpen,
    AttemptReleasedAtDrain,
    AttemptFailed,
    ChangeToken,
    AppDatabaseWithoutListen,
    ChildProcessFacts,
    CreatedByNoRun,
    DrainClock,
    DrainClockRunning,
    NoDrainClock,
    EncodedError,
    ErrorDataErased,
    EncodedValue,
    EndedBy,
    EndHookOf,
    EndHooksStarted,
    EventAtPosition,
    FeedEvent,
    FeedPosition,
    FeedStart,
    Fire,
    FiredRun,
    FireRefusalCode,
    FireRefused,
    HealthCheck,
    HealthCheckName,
    HealthCheckStatus,
    HealthReport,
    HeldCallRefusalCode,
    RefusedHeldCallCount,
    RefusedHeldCalls,
    Origin,
    OutputChunk,
    OutputPosition,
    Page,
    PageCursor,
    Quarantine,
    QuarantineId,
    QueueState,
    QueueStateCode,
    BlockedEventLoop,
    CrashedAlone,
    OnTest,
    PassedMemoryLimitAlone,
    RunsAlone,
    RunsAloneCause,
    SetByOperator,
    SharesProcess,
    Stuck,
    RegisteredVersion,
    RegisteredWorkflow,
    ReplyNotComingCause,
    RerunOf,
    RunForm,
    RunLimitState,
    RunPage,
    RunSummary,
    ScheduledFire,
    ScheduleOwner,
    ScheduleState,
    ScheduleStateCode,
    SentByCaller,
    SentByRun,
    SignalAwaitingReply,
    OpenStepRun,
    StepEnded,
    StepFacts,
    StepHasNoRun,
    StepHasRun,
    StepOpen,
    StepKeptRunning,
    StepRun,
    StepRunNotMadeYet,
    StepSkipped,
    StepKind,
    StepState,
    StepStateCode,
    TaskRunId,
    TaskRunRef,
    TaskRunFacts,
    WorkerFacts,
    WorkerId,
    WorkerStateCode,
    WorkerWithoutSnapshot,
    WorkflowRunEvent,
    WorkflowRunId,
    WorkflowRunFacts,
)
from perennial.core.zone_key import zone_key_of
from perennial.core.check_problem_codes import check_problem_code_of
from perennial.core.codec import (
    decode_bytes,
    cancelled_end,
    deadline_cause_from_code,
    deadline_passed_end,
    decode_error_outcome,
    encode_value,
    end_join_not_met_end,
    system_failure_end,
)
from perennial.core.codec_failures import DecodeFailure
from perennial.core.events_conv import decode_feed_event_raw, decode_workflow_run_event_raw
from perennial.core.end_kind import run_end_kind_of
from perennial.core.outcome_map import WriteVerb, failed_write, not_read, reason_of, value_unreadable
from perennial.core.refusals import CallAgainWire, LostWriteWire, ScheduleNameTakenWire, decode_refusal
from perennial.core.text_refusal import text_refusal
from perennial.core.wire_kinds import wire_run_form, wire_run_id
from perennial.core.wire_sends import _encoded, form_of_ref, zone_missing_refusal

from perennial._outcome_support import is_instance_of_class_without_marking

if TYPE_CHECKING:
    from perennial._app import RunFilter
    from perennial._definitions import (
        AnySignal,
        DatabaseStepTask,
        PublishedValue,
        Retention,
        SchedulePattern,
        Task,
        WorkflowDefinition,
    )

_EPOCH: Final[datetime] = datetime(1970, 1, 1, tzinfo=timezone.utc)

_STEP_SUBJECT: Final[ReasonSubject] = ReasonSubject(call=CallName.STEP, target=None)
"""The subject of each end that `app.step` reads."""


def _limit_place_from_wire(raw: str) -> LimitPlace:
    return LimitPlace(raw)


def _expected_name(name: str | None) -> str | None:
    return name if name else None


def _decoded_or_unreadable(decoded: Ok[object] | Err[DecodeFailure], call: CallName) -> Ok[object] | NotRead[DeployError[DeployCode]]:
    """The decoded value, or the `NotRead` answer for a stored value that does not decode."""
    if isinstance(decoded, Err):
        return value_unreadable(call, decoded.error)
    return decoded


def _completed_or_unreadable(
    decoded: Ok[object] | Err[DecodeFailure], call: CallName
) -> Completed[object] | NotRead[DeployError[DeployCode]]:
    """`Completed(value)`, or the `NotRead` answer for a stored value that does not decode."""
    if isinstance(decoded, Err):
        return value_unreadable(call, decoded.error)
    return Completed(decoded.value)


def _outcome_or_unreadable(decoded: Ok[object] | Err[DecodeFailure], call: CallName) -> object:
    """The decoded end of a failed run, or the `NotRead` answer for stored error data that does not decode."""
    if isinstance(decoded, Err):
        return value_unreadable(call, decoded.error)
    return decoded.value


def _value_erased(call: CallName) -> NotRead[ValueErased]:
    return NotRead(ValueErased(subject=ReasonSubject(call=call, target=None), detail='value erased by codec'))


def _ref_types(
    ref: TaskRunRef[Any, Any, Any] | AnyWorkflowRunRef,
) -> tuple[object, object, Mapping[str, type], bool]:
    defn = ref._definition
    if defn is None:
        return EncodedValue, EncodedValue, {}, True
    # A definition that a ref holds is a task, a graph workflow or a durable function; each has these three members.
    # SAFETY: a definition held by a ref is a task, graph or durable function with these three members; the runtime type arguments stay `Any`.
    definition = cast('Any', defn)
    # SAFETY: each definition stores its declared input type as an object typing form.
    return (
        # SAFETY: the definition's input type is an object typing form.
        cast('object', definition._input_type),
        # SAFETY: the definition's output type is an object typing form.
        cast('object', definition._ok_type),
        # SAFETY: the definition's error map maps each error code to its declared error class.
        cast('Mapping[str, type]', definition._error_map),
        False,
    )


# SAFETY: the origin of a run has one generated class in each answer (`wire_ops`) and the classes have the same shape; the function reads the class name suffix first and then only the attributes that the class of that origin declares.
def _origin_from_wire(origin: Any) -> Origin:
    name = type(origin).__name__
    if name.endswith('ScheduledFire'):
        return ScheduledFire(schedule=origin.schedule, fire_time=origin.fire_time)
    if name.endswith('SentByRun'):
        r = origin.run
        return SentByRun(run_id=wire_run_id(r.kind, r.id, 'wire.origin'), step=origin.step)
    if name.endswith('RerunOf'):
        s = origin.source
        return RerunOf(source=wire_run_id(s.kind, s.id, 'wire.origin'))
    if name.endswith('EndHookOf'):
        return EndHookOf(run_id=WorkflowRunId._from_uuid(origin.run), step=origin.step)
    if name.endswith('SentByCaller'):
        return SentByCaller()
    raise PerennialDefect('wire.origin', f'core fact broken: the run origin {name} is none of the five origins')


# SAFETY: the run record of a task state answer; its generated class (`wire_ops`) is read only through `.origin`, which `_origin_from_wire` takes.
def _origin_from_task_state(run: Any) -> Origin:
    return _origin_from_wire(run.origin)


# SAFETY: the run record of a workflow state answer, one generated class in each answer (`wire_ops`); it is read only through `.origin`, which `_origin_from_wire` takes.
def _origin_from_wf_state(run: Any) -> Origin:
    return _origin_from_wire(run.origin)


# SAFETY: `raw` is the idempotency key of the answer: `None`, a decoded key with `text`, or an erased key with `erased`; the `match` below accepts only those and raises a defect for every other value.
def _decode_idempotency_key(raw: object, call: CallName) -> str | ValueErased | None:
    match raw:
        case None:
            return None
        case object(text=str() as text):
            return text
        case object(erased=object()):
            return ValueErased(subject=ReasonSubject(call=call, target=None), detail='value erased by codec')
        case _:
            raise PerennialDefect('wire.idempotency_key', f'core fact broken: the key of the run is none of absent, decoded or erased (found {type(raw).__name__})')


# SAFETY: `raw` is the quarantine record of a run in one of several answers, one generated class in each answer (`wire_ops`); the function reads only `id`, `reason`, `detail` and `since`, which all of them declare.
def _quarantine_of(raw: Any, run: uuid.UUID) -> Quarantine:
    return Quarantine(
        id=QuarantineId._from_parts(raw.id, run), reason=QuarantineReason(raw.reason), detail=raw.detail, since=raw.since
    )


# SAFETY: `quarantine` is the quarantine record of a run in one of several answers, one generated class in each answer (`wire_ops`) or `None`; `need` refuses `None` and `_quarantine_of` reads the record.
def workflow_status_of(
    code: WorkflowRunStateCode,
    *,
    run: uuid.UUID,
    quarantine: Any,
    pause_reason: str | None,
    end_kind: str | None,
    subject: str,
) -> WorkflowRunState:
    """The state of a workflow run with the data of that state only. A state whose data the core did not give is a
    defect that names it."""

    def need[T](value: T | None, what: str) -> T:
        if value is None:
            raise PerennialDefect(subject, f'core fact missing: {what} of a run in the state {code.value}')
        return value

    match code:
        case WorkflowRunStateCode.ACTIVE | WorkflowRunStateCode.ENDING:
            return WorkflowRunOpen(code=code)
        case WorkflowRunStateCode.PAUSED:
            return WorkflowRunPaused(pause_reason=PauseReason(need(pause_reason, 'the pause reason')))
        case WorkflowRunStateCode.QUARANTINED | WorkflowRunStateCode.QUARANTINED_WHILE_ENDING:
            return WorkflowRunQuarantined(code=code, quarantine=_quarantine_of(need(quarantine, 'the quarantine'), run))
        case WorkflowRunStateCode.QUARANTINED_WHILE_PAUSED:
            return WorkflowRunQuarantinedWhilePaused(
                quarantine=_quarantine_of(need(quarantine, 'the quarantine'), run),
                pause_reason=PauseReason(need(pause_reason, 'the pause reason')),
            )
        case WorkflowRunStateCode.ENDED:
            return RunEnded(end=run_end_kind_of(need(end_kind, 'the end'), subject))


# SAFETY: `detail` is the workflow state record of one of several answers; the core gives each answer its own generated class (`wire_ops`), and the classes of the answers that this function serves have the same attributes; the function reads only attributes that the generated classes declare.
def decode_wf_state_record(detail: Any, call: CallName) -> WorkflowRunFacts:
    run = detail.run
    form = wire_run_form(run.form, call.value)
    return WorkflowRunFacts(
        state=workflow_status_of(
            WorkflowRunStateCode(run.state_code),
            run=run.workflow_run_id,
            quarantine=run.quarantine,
            pause_reason=run.pause_reason,
            end_kind=run.end_kind,
            subject=f'ctx.{call.value}',
        ),
        allowed_commands=frozenset(WorkflowCommand(c) for c in run.allowed_commands),
        workflow_name=run.workflow_name,
        workflow_version=run.version,
        form=form,
        origin=_origin_from_wf_state(run),
        started_at=run.started_at,
        due_at=run.due_at,
        deadline=run.deadline,
        idempotency_key=_decode_idempotency_key(run.idempotency_key, call),
        limit_place=_limit_place_from_wire(run.limit_place),
        end_requested_at=run.end_requested_at,
        end_window_ends_at=run.end_window_ends_at,
        pending_version_move=run.pending_version,
        trace_id=run.trace_id,
    )


def task_status_of(state_code: TaskRunStateCode, end_kind: str | None, subject: str) -> TaskRunState:
    match state_code:
        case TaskRunStateCode.ENDED:
            if end_kind is None:
                raise PerennialDefect(subject, 'core fact missing: the end of a task run in the state ENDED')
            return RunEnded(end=run_end_kind_of(end_kind, subject))
        case (
            TaskRunStateCode.WAITING
            | TaskRunStateCode.WAITS_FOR_WORKFLOW_RUN
            | TaskRunStateCode.CLAIMED
            | TaskRunStateCode.RUNNING
            | TaskRunStateCode.CANCELLING
        ):
            return TaskRunOpen(code=state_code)


def task_queue_of(queue: wo.ReadTaskStateAnsRunQueue | wc.CtxReadOtherRunAnsTaskStateStateRunQueue) -> TaskRunQueue:
    """Where the task run waits: a queue by name, or the wake-up of its workflow run (an inline or a database step)."""
    match queue:
        case wo.ReadTaskStateAnsRunQueueNamed(name=name) | wc.CtxReadOtherRunAnsTaskStateStateRunQueueNamed(name=name):
            return OnQueue(name=name)
        case wo.ReadTaskStateAnsRunQueueInlineStep() | wc.CtxReadOtherRunAnsTaskStateStateRunQueueInlineStep():
            return InlineStepRun()
        case wo.ReadTaskStateAnsRunQueueDatabaseStep() | wc.CtxReadOtherRunAnsTaskStateStateRunQueueDatabaseStep():
            return DatabaseStepRun()


# SAFETY: `ans` is the task state record of a plain read or a context read; the core gives each answer its own generated class (`wire_ops`), and the classes of the answers that this function serves have the same attributes; the function reads only attributes that the generated classes declare.
def decode_task_state_record(ans: Any, call: CallName) -> TaskRunFacts:
    """Decode a task run state answer of a plain read or of a context read (both carry `run`, `state`, `limit_place`)."""
    run = ans.run
    live_facts = getattr(ans.state, 'facts', None)
    if live_facts is not None:
        status = task_status_of(TaskRunStateCode(live_facts.state_code), None, f'ctx.{call.value}')
    else:
        status = RunEnded(end=run_end_kind_of(ans.state.end.outcome, f'ctx.{call.value}'))
    return TaskRunFacts(
        state=status,
        task_name=run.task_name,
        queue=task_queue_of(run.queue),
        origin=_origin_from_task_state(run),
        sent_at=run.sent_at,
        due_at=run.due_at,
        start_by=run.deadline,
        idempotency_key=_decode_idempotency_key(run.idempotency_key, call),
        operation_key=run.operation_key,
        priority=run.priority,
        limit_place=_limit_place_from_wire(ans.limit_place),
        trace_id=run.trace_id,
    )


# --- Reads & Waits


def build_state_call(run: TaskRunRef[Any, Any, Any] | AnyWorkflowRunRef) -> tuple[bytes, bytes]:
    if isinstance(run, TaskRunRef):
        return wo.encode_read_task_state(wo.ReadTaskStateReq(run=run.id._uuid, expected=_expected_name(run._task_name)))
    return wo.encode_read_workflow_state(
        wo.ReadWorkflowStateReq(run=run.id._uuid, expected=_expected_name(run._workflow_name), form=form_of_ref(run))
    )


def decode_state_reply(
    answered: bool, meta: bytes, values: bytes, run: TaskRunRef[Any, Any, Any] | AnyWorkflowRunRef
) -> StateReadOutcome[TaskRunFacts | WorkflowRunFacts]:
    if not answered:
        # SAFETY: the call's own decoder gives the narrow reason union of this call.
        return cast('StateReadOutcome[TaskRunFacts | WorkflowRunFacts]', not_read(decode_refusal(meta), CallName.STATE, lambda r: r))
    if isinstance(run, TaskRunRef):
        return Found(decode_task_state_record(wo.decode_read_task_state_answer(meta, values), CallName.STATE))
    return Found(decode_wf_state_record(wo.decode_read_workflow_state_answer(meta, values), CallName.STATE))


def build_input_call(run: TaskRunRef[Any, Any, Any] | AnyWorkflowRunRef) -> tuple[bytes, bytes]:
    if isinstance(run, TaskRunRef):
        return wo.encode_read_task_input(wo.ReadTaskInputReq(run=run.id._uuid, expected=_expected_name(run._task_name)))
    return wo.encode_read_workflow_input(
        wo.ReadWorkflowInputReq(run=run.id._uuid, expected=_expected_name(run._workflow_name), form=form_of_ref(run))
    )


def decode_input_reply(
    answered: bool, meta: bytes, values: bytes, run: TaskRunRef[Any, Any, Any] | AnyWorkflowRunRef
) -> InputReadOutcome[object]:
    if not answered:
        # SAFETY: the call's own decoder gives the narrow reason union of this call.
        return cast('InputReadOutcome[object]', not_read(decode_refusal(meta), CallName.INPUT, lambda r: r))
    raw = (
        wo.decode_read_task_input_answer(meta, values)
        if isinstance(run, TaskRunRef)
        else wo.decode_read_workflow_input_answer(meta, values)
    )
    in_tp, _, _, _ = _ref_types(run)
    stored = _decoded_or_unreadable(decode_bytes(raw, in_tp), CallName.INPUT)
    if isinstance(stored, NotRead):
        # SAFETY: the stored-value failure is `RUN_VALUE_UNREADABLE`, a deploy code of `InputReadDeploy`.
        return cast('InputReadOutcome[object]', stored)
    return Found(stored.value)


def build_published_call(
    run: TaskRunRef[Any, Any, Any] | AnyWorkflowRunRef, published: PublishedValue[Any]
) -> tuple[bytes, bytes]:
    if isinstance(run, TaskRunRef):
        return wo.encode_read_task_published(
            wo.ReadTaskPublishedReq(run=run.id._uuid, expected=_expected_name(run._task_name), value=published.name)
        )
    return wo.encode_read_workflow_published(
        wo.ReadWorkflowPublishedReq(run=run.id._uuid, expected=_expected_name(run._workflow_name), form=form_of_ref(run), value=published.name)
    )


def decode_published_reply[V](
    answered: bool,
    meta: bytes,
    values: bytes,
    run: TaskRunRef[Any, Any, Any] | AnyWorkflowRunRef,
    published: PublishedValue[V],
) -> PublishedReadOutcome[V]:
    if not answered:
        # SAFETY: the call's own decoder gives the narrow reason union of this call.
        return cast('PublishedReadOutcome[V]', not_read(decode_refusal(meta), CallName.PUBLISHED, lambda r: r))
    ans: wo.ReadTaskPublishedAns | wo.ReadWorkflowPublishedAns = (
        wo.decode_read_task_published_answer(meta, values)
        if isinstance(run, TaskRunRef)
        else wo.decode_read_workflow_published_answer(meta, values)
    )
    if isinstance(ans, (wo.ReadTaskPublishedAnsNotPublishedYet, wo.ReadWorkflowPublishedAnsNotPublishedYet)):
        return NotPublishedYet()
    stored = _decoded_or_unreadable(decode_bytes(ans.value, published._value_type), CallName.PUBLISHED)
    if isinstance(stored, NotRead):
        # SAFETY: the stored-value failure is `RUN_VALUE_UNREADABLE`, a deploy code of `PublishedReadDeploy`.
        return cast('PublishedReadOutcome[V]', stored)
    # SAFETY: the stored value decoded with the declared value type of `published`.
    return Published(cast('V', stored.value))


def _attempt_worker(worker_id: int | None) -> WorkerId:
    if worker_id is None:
        raise PerennialDefect('app.attempts', 'an attempt named no worker')
    return WorkerId._from_int(worker_id)


def _attempt_time(value: datetime | None, fact: str) -> datetime:
    if value is None:
        raise PerennialDefect('app.attempts', f'an attempt named no {fact}')
    return value


def decode_attempts_reply(answered: bool, meta: bytes, values: bytes) -> AttemptsReadOutcome:
    """One attempt row of the read. A waiting attempt that no worker claimed does not reach this read.

    A live row always names its worker and its claim time. `began_at` is absent until the body starts.
    A drain release and an ended attempt always name the worker, the claim time and the begin time.
    A fact the core always sends, and that is absent, is a defect that names the fact.
    """
    if not answered:
        # SAFETY: the call's own decoder gives the narrow reason union of this call.
        return cast('AttemptsReadOutcome', not_read(decode_refusal(meta), CallName.ATTEMPTS, lambda r: r))
    ans = wo.decode_read_attempts_answer(meta, values)
    out: list[AttemptFacts] = []
    for item in ans.attempts:
        worker = _attempt_worker(item.worker_id)
        claimed_at = _attempt_time(item.claimed_at, 'claim time')
        match item.status:
            case wo.ReadAttemptsAnsAttemptsItemStatusLive():
                out.append(
                    AttemptOpen(
                        number=item.attempt, worker=worker, claimed_at=claimed_at, began_at=item.began_at, claims=item.claims
                    )
                )
            case wo.ReadAttemptsAnsAttemptsItemStatusReleasedAtDrain():
                out.append(
                    AttemptReleasedAtDrain(
                        number=item.attempt,
                        worker=worker,
                        claimed_at=claimed_at,
                        began_at=_attempt_time(item.began_at, 'begin time'),
                        claims=item.claims,
                        released_at=_attempt_time(item.ended_at, 'release time'),
                    )
                )
            case wo.ReadAttemptsAnsAttemptsItemStatusSuperseded() | wo.ReadAttemptsAnsAttemptsItemStatusFinal():
                end_obj = _decode_attempt_end(item, _attempt_time(item.ended_at, 'end time'))
                if isinstance(end_obj, NotRead):
                    # SAFETY: the failure is `RUN_VALUE_UNREADABLE`, a deploy code of `StateReadDeploy`.
                    return cast('AttemptsReadOutcome', end_obj)
                out.append(
                    AttemptEnded(
                        number=item.attempt,
                        worker=worker,
                        claimed_at=claimed_at,
                        began_at=_attempt_time(item.began_at, 'begin time'),
                        claims=item.claims,
                        end=end_obj,
                        ended_how=None if item.ended_how is None else BuiltInCode(item.ended_how),
                        exit_kind=None if item.exit_kind is None else ChildProcessExitKind(item.exit_kind),
                        exit_value=item.exit_value,
                    )
                )
    return Found(tuple(out))


def _decode_attempt_end(
    item: wo.ReadAttemptsAnsAttemptsItem, ended_at: datetime
) -> AttemptCompleted | AttemptFailed | AttemptEndedByEngine | AttemptCancelled | NotRead[DeployError[DeployCode]]:
    """How an ended attempt ended, or `NotRead` when the data of its error is no text."""
    cause = item.cause
    match cause:
        case wo.ReadAttemptsAnsAttemptsItemCauseNoCause():
            return AttemptCompleted(ended_at=ended_at)
        case wo.ReadAttemptsAnsAttemptsItemCauseDeclaredError(error=error):
            match item.error_data:
                case wo.ReadAttemptsAnsAttemptsItemErrorDataErased():
                    data: EncodedValue | ErrorDataErased | None = ErrorDataErased()
                case wo.ReadAttemptsAnsAttemptsItemErrorDataDecoded(value=value):
                    stored = _decoded_or_unreadable(decode_bytes(value, EncodedValue), CallName.ATTEMPTS)
                    if isinstance(stored, NotRead):
                        return stored
                    # SAFETY: `decode_bytes` with the target `EncodedValue` gives a value of that type.
                    data = cast('EncodedValue', stored.value)
                case None:
                    data = None
            return AttemptFailed(error=EncodedError(code=error.code, data=data), ended_at=ended_at)
        case wo.ReadAttemptsAnsAttemptsItemCauseCancel(cause=cancel_cause):
            return AttemptCancelled(cause=CancelCause(cancel_cause), ended_at=ended_at)
        case wo.ReadAttemptsAnsAttemptsItemCauseStoppedAtStopRequest():
            raise PerennialDefect(
                'wire.attempts', 'the attempts read gives a stopped attempt its cancel cause, never as a stop request'
            )
        case wo.ReadAttemptsAnsAttemptsItemCauseBuiltIn(code=code_text):
            return AttemptEndedByEngine(
                code=BuiltInCode(code_text), ended_by=_attempt_ended_by(item.ended_by), ended_at=ended_at
            )
        case wo.ReadAttemptsAnsAttemptsItemCauseDeadline(cause=deadline_cause):
            return AttemptEndedByEngine(
                code=DeadlineCause(deadline_cause), ended_by=_attempt_ended_by(item.ended_by), ended_at=ended_at
            )
        case _:
            assert_never(cause)


def _attempt_ended_by(ended_by: str | None) -> EndedBy:
    match ended_by:
        case 'WORKER':
            return EndedBy.WORKER
        case 'RECOVERY':
            return EndedBy.RECOVERY
        case None:
            raise PerennialDefect('wire.attempts', 'core fact missing: an ended attempt has no ended_by')
        case other:
            raise PerennialDefect('wire.attempts', f'core fact broken: the ended_by of an ended attempt is {other!r}')


class StepRunRule(Enum):
    """What the run of a step of one kind is. The core's step writers decide it: see `step_run_rule_of`."""

    MAY_MAKE_A_RUN = 'MAY_MAKE_A_RUN'
    NEVER_MAKES_A_RUN = 'NEVER_MAKES_A_RUN'


def step_run_rule_of(kind: StepKind) -> StepRunRule:
    """The run rule of a step kind (an exhaustive match: a new kind fails the type check).

    - A task, an inline task, a database step, a child workflow, a send, a start, a signal, a signal-or-start and a
      recorded command may make a run. The core writes such a step ended with no run when the step ended before it
      made one: its run limit was full, its deadline had passed, its call was refused, or the child was too deep.
    - Every other kind (a sleep, a signal wait, a join, ...) never makes a run.
    """
    match kind:
        case (
            StepKind.TASK | StepKind.INLINE_TASK | StepKind.DATABASE_STEP | StepKind.CHILD | StepKind.SEND
            | StepKind.START | StepKind.SIGNAL | StepKind.SIGNAL_OR_START | StepKind.RECORDED_COMMAND
        ):
            return StepRunRule.MAY_MAKE_A_RUN
        case (
            StepKind.SLEEP | StepKind.SIGNAL_WAIT | StepKind.JOIN | StepKind.PUBLISHED_VALUE
            | StepKind.RECORDED_VALUE | StepKind.WAIT_FOR_FIRST | StepKind.WAIT_FOR_ALL | StepKind.STOP_STEPS
            | StepKind.RECORDED_READ | StepKind.REPLY
        ):
            return StepRunRule.NEVER_MAKES_A_RUN


def _run_id_of_step(item: wo.ReadStepsAnsItemsItem | wo.ReadStepAns) -> TaskRunId | WorkflowRunId | None:
    if item.task_run_id is not None:
        return TaskRunId._from_uuid(item.task_run_id)
    if item.child_workflow_run_id is not None:
        return WorkflowRunId._from_uuid(item.child_workflow_run_id)
    if item.target_workflow_run_id is not None:
        return WorkflowRunId._from_uuid(item.target_workflow_run_id)
    return None


def _ended_step_run(kind: StepKind, number: int, run_id: TaskRunId | WorkflowRunId | None) -> StepRun:
    rule = step_run_rule_of(kind)
    match (rule, run_id):
        case (StepRunRule.NEVER_MAKES_A_RUN, None):
            return StepHasNoRun()
        case (StepRunRule.NEVER_MAKES_A_RUN, _):
            raise PerennialDefect('wire.step', f'core fact broken: step {number} of kind {kind.value} has no run, but the core named one')
        case (StepRunRule.MAY_MAKE_A_RUN, None):
            return StepHasNoRun()
        case (StepRunRule.MAY_MAKE_A_RUN, run):
            return StepHasRun(run_id=run)


def _open_step_run(kind: StepKind, number: int, run_id: TaskRunId | WorkflowRunId | None) -> OpenStepRun:
    rule = step_run_rule_of(kind)
    match (rule, run_id):
        case (StepRunRule.NEVER_MAKES_A_RUN, None):
            return StepHasNoRun()
        case (StepRunRule.NEVER_MAKES_A_RUN, _):
            raise PerennialDefect('wire.step', f'core fact broken: step {number} of kind {kind.value} has no run, but the core named one')
        case (StepRunRule.MAY_MAKE_A_RUN, None):
            return StepRunNotMadeYet()
        case (StepRunRule.MAY_MAKE_A_RUN, run):
            return StepHasRun(run_id=run)


def _step_deadline_cause_from_wire(
    outcome: wo.ReadStepsAnsItemsItemOutcome | wo.ReadStepAnsOutcome | None,
) -> DeadlineCause | None:
    match outcome:
        case wo.ReadStepAnsOutcomeDeadlinePassed(cause=c):
            return DeadlineCause(c)
        case wo.ReadStepAnsOutcomeSystemFailure(code=code):
            match code:
                case wo.ReadStepAnsOutcomeSystemFailureCodeBuiltIn(code=c):
                    return deadline_cause_from_code(c)
                case wo.ReadStepAnsOutcomeSystemFailureCodeWorkflowFailureCause():
                    return None
                case _:
                    assert_never(code)
        case wo.ReadStepAnsOutcomeFailed(code=c):
            return deadline_cause_from_code(c)
        case (
            wo.ReadStepAnsOutcomeSucceeded()
            | wo.ReadStepAnsOutcomeSignalConsumed()
            | wo.ReadStepAnsOutcomeCancelled()
            | wo.ReadStepAnsOutcomeEndJoinNotMet()
            | wo.ReadStepAnsOutcomeEndJoinNotMetErased()
            | wo.ReadStepAnsOutcomeNodeSkipped()
            | wo.ReadStepAnsOutcomeChildStepKeptRunning()
            | None
        ):
            return None


def _step_end_from_wire(
    item: wo.ReadStepsAnsItemsItem | wo.ReadStepAns,
) -> RunEndKind:
    if item.end is None:
        raise PerennialDefect('wire.step', f'core fact missing: a step in state {item.state} has no end')
    end = run_end_kind_of(item.end, 'wire.step')
    if end is RunEndKind.FAILED and _step_deadline_cause_from_wire(item.outcome) is not None:
        return RunEndKind.DEADLINE_PASSED
    return end


def _step_facts_from_wire(item: wo.ReadStepsAnsItemsItem | wo.ReadStepAns) -> StepFacts:
    run_id = _run_id_of_step(item)
    state = StepStateCode(item.state)
    number, node, kind, recorded_at = item.step_seq, item.node_id, StepKind(item.kind), item.recorded_at
    match state:
        case StepStateCode.PENDING | StepStateCode.READY | StepStateCode.STARTED:
            if item.end is not None:
                raise PerennialDefect('wire.step', f'core fact broken: a step in state {state.value} has an end')
            return StepOpen(
                number=number, node=node, kind=kind, state=state, run=_open_step_run(kind, number, run_id),
                recorded_at=recorded_at,
            )
        case StepStateCode.SUCCEEDED | StepStateCode.FAILED | StepStateCode.CANCELLED:
            if item.ended_at is None:
                raise PerennialDefect('wire.step', f'core fact missing: step {number} in state {state.value} has no end time')
            return StepEnded(
                number=number, node=node, kind=kind, run=_ended_step_run(kind, number, run_id), recorded_at=recorded_at,
                ended_at=item.ended_at, end=_step_end_from_wire(item),
            )
        case StepStateCode.SKIPPED:
            return StepSkipped(number=number, node=node, kind=kind, state=state, recorded_at=recorded_at)
        case StepStateCode.KEPT_RUNNING:
            kept = item.outcome
            if not isinstance(kept, (wo.ReadStepsAnsItemsItemOutcomeChildStepKeptRunning, wo.ReadStepAnsOutcomeChildStepKeptRunning)):
                raise PerennialDefect('wire.step', 'core fact missing: a kept step carries no child run and no end of the parent run')
            return StepKeptRunning(
                number=number, node=node, kind=kind, state=state, child=WorkflowRunId._from_uuid(kept.child),
                recorded_at=recorded_at, parent_ended_at=kept.parent_ended_at,
            )


def decode_steps_reply(answered: bool, meta: bytes, values: bytes) -> DurableStepsReadOutcome:
    if not answered:
        # SAFETY: the call's own decoder gives the narrow reason union of this call.
        return cast('DurableStepsReadOutcome', not_read(decode_refusal(meta), CallName.STEPS, lambda r: r))
    ans = wo.decode_read_steps_answer(meta, values)
    items = tuple(_step_facts_from_wire(it) for it in ans.items)
    nxt = None if ans.next is None else PageCursor._from_raw(ans.next)
    return Found(Page(items, nxt))


type StepReadDefinition = Task[Any, Any, Any] | DatabaseStepTask[Any, Any, Any] | WorkflowDefinition | type[AnySignal]
"""What `app.step` names: the definition that the step runs, or the signal that a signal wait node of a graph waits for."""


def _named_definition(definition: StepReadDefinition) -> wo.ReadStepReqDefinition:
    """The definition as the core compares it with the step.

    Raises PerennialDefect for a class that `@perennial.signal` does not decorate: the read cannot name its signal."""
    from perennial._definitions import AnyWorkflow

    if isinstance(definition, type):
        signal_name = signal_name_of(definition)
        if signal_name is None:
            raise PerennialDefect('app.step', f'signal class {definition.__name__} is not decorated with @perennial.signal')
        return wo.ReadStepReqDefinition(kind='signal', name=signal_name)
    if isinstance(definition, AnyWorkflow):
        return wo.ReadStepReqDefinition(kind='workflow', name=definition.name)
    return wo.ReadStepReqDefinition(kind='task', name=definition.name)


def _output_and_errors(definition: StepReadDefinition) -> tuple[object, Mapping[str, type]]:
    """The type of the value and the declared errors of a step of `definition`. The value of a signal wait node is the
    payload of its signal, and it declares no error."""
    if isinstance(definition, type):
        return definition, {}
    return definition._ok_type, definition._error_map


def build_step_call(run: AnyWorkflowRunRef, step: str | int, definition: StepReadDefinition) -> tuple[bytes, bytes]:
    step_arg: wo.ReadStepReqStep = (
        wo.ReadStepReqStepNode(node=step) if isinstance(step, str) else wo.ReadStepReqStepNumber(number=step)
    )
    req = wo.ReadStepReq(
        run=run.id._uuid,
        expected=_expected_name(run._workflow_name),
        form=form_of_ref(run),
        step=step_arg,
        definition=_named_definition(definition),
    )
    return wo.encode_read_step(req)


def decode_step_reply(
    answered: bool,
    meta: bytes,
    values: bytes,
    definition: StepReadDefinition,
) -> DurableStepReadOutcome[StepState[object, object]]:
    if not answered:
        # SAFETY: the call's own decoder gives the narrow reason union of this call.
        return cast('DurableStepReadOutcome[StepState[object, object]]', not_read(decode_refusal(meta), CallName.STEP, lambda r: r))
    ans = wo.decode_read_step_answer(meta, values)
    facts = _step_facts_from_wire(ans)
    ok_type, error_map = _output_and_errors(definition)
    outcome: Any = _decode_step_outcome_wire(ans.outcome, ans.ended_at, ans.step_seq, ok_type, error_map)
    if is_instance_of_class_without_marking(outcome, NotRead):
        return outcome
    return Found(StepState(facts, outcome))


# SAFETY: `ok_tp` is a Python type expression (the declared result of the step) that the standard library has no type for; `decode_bytes` reads it with `get_origin`, `get_args` and `isinstance` checks.
def _decode_step_outcome_wire(
    out: wo.ReadStepAnsOutcome | None,
    step_ended_at: datetime | None,
    step_seq: int,
    ok_tp: object,
    error_map: Mapping[str, type],
) -> object:
    if out is None:
        return SubjectNotEnded()

    def ended_at() -> datetime:
        if step_ended_at is None:
            raise PerennialDefect('wire.step', f'core fact missing: step {step_seq} has an outcome that needs an end time, and no end time')
        return step_ended_at

    match out:
        case wo.ReadStepAnsOutcomeSucceeded(value=v):
            if isinstance(v, wo.ReadStepAnsOutcomeSucceededValueErased):
                return _value_erased(CallName.STEP)
            return _completed_or_unreadable(decode_bytes(v.value, ok_tp, error_map=error_map), CallName.STEP)
        case wo.ReadStepAnsOutcomeFailed(code=code, message=msg, data=data):
            if isinstance(data, wo.ReadStepAnsOutcomeFailedDataErased):
                return _value_erased(CallName.STEP)
            data_bytes = None if data is None else data.value
            return _outcome_or_unreadable(
                decode_error_outcome(code, msg, data_bytes, error_map, ended_at=ended_at(), reason_subject=_STEP_SUBJECT), CallName.STEP
            )
        case wo.ReadStepAnsOutcomeSignalConsumed(payload=p):
            if isinstance(p, wo.ReadStepAnsOutcomeSignalConsumedPayloadErased):
                return _value_erased(CallName.STEP)
            if p is None:
                raise PerennialDefect('wire.read_step', 'core contract broken: a consumed signal has no payload')
            return _completed_or_unreadable(decode_bytes(p.value, ok_tp), CallName.STEP)
        case wo.ReadStepAnsOutcomeSystemFailure(code=c, message=msg):
            match c:
                case wo.ReadStepAnsOutcomeSystemFailureCodeBuiltIn(code=code_text):
                    deadline = deadline_cause_from_code(code_text)
                    if deadline is not None:
                        return deadline_passed_end(deadline, ended_at(), subject=_STEP_SUBJECT)
                    sf_code: BuiltInCode | WorkflowFailureCause = BuiltInCode(code_text)
                case wo.ReadStepAnsOutcomeSystemFailureCodeWorkflowFailureCause(cause=failure_cause):
                    sf_code = WorkflowFailureCause(failure_cause)
                case _:
                    assert_never(c)
            return system_failure_end(sf_code, msg, ended_at(), subject=_STEP_SUBJECT)
        case wo.ReadStepAnsOutcomeCancelled(cause=c):
            return cancelled_end(CancelCause(c), ended_at(), subject=_STEP_SUBJECT)
        case wo.ReadStepAnsOutcomeDeadlinePassed(cause=c):
            return deadline_passed_end(DeadlineCause(c), ended_at(), subject=_STEP_SUBJECT)
        case wo.ReadStepAnsOutcomeEndJoinNotMet(not_completed=nc, total=tot):
            return end_join_not_met_end(nc, tot, ended_at(), subject=_STEP_SUBJECT)
        case wo.ReadStepAnsOutcomeEndJoinNotMetErased():
            return _value_erased(CallName.STEP)
        case wo.ReadStepAnsOutcomeNodeSkipped(node=n):
            return NotCompleted(
                NodeSkipped(node=n, subject=_STEP_SUBJECT, detail='the node was skipped')
            )
        case wo.ReadStepAnsOutcomeChildStepKeptRunning(child=cid, parent_ended_at=at):
            return NotCompleted(
                ChildStepKeptRunning(
                    child=WorkflowRunId._from_uuid(cid),
                    parent_ended_at=at,
                    subject=_STEP_SUBJECT,
                    detail='the parent run ended and the child run of this step kept running',
                )
            )
        case _:
            assert_never(out)


def build_end_hooks_call(run: AnyWorkflowRunRef, step: str | int | None) -> tuple[bytes, bytes]:
    if step is None:
        return wo.encode_read_run_end_hooks(
            wo.ReadRunEndHooksReq(run=run.id._uuid, expected=_expected_name(run._workflow_name), form=form_of_ref(run))
        )
    step_arg: wo.ReadStepEndHooksReqStep = (
        wo.ReadStepEndHooksReqStepNode(node=step) if isinstance(step, str) else wo.ReadStepEndHooksReqStepNumber(number=step)
    )
    return wo.encode_read_step_end_hooks(
        wo.ReadStepEndHooksReq(run=run.id._uuid, expected=_expected_name(run._workflow_name), form=form_of_ref(run), step=step_arg)
    )


def decode_end_hooks_reply(answered: bool, meta: bytes, values: bytes, has_step: bool) -> EndHooksReadOutcome:
    if not answered:
        # SAFETY: the call's own decoder gives the narrow reason union of this call.
        return cast('EndHooksReadOutcome', not_read(decode_refusal(meta), CallName.END_HOOKS, lambda r: r))
    ans: wo.ReadRunEndHooksAns | wo.ReadStepEndHooksAns = (
        wo.decode_read_step_end_hooks_answer(meta, values)
        if has_step
        else wo.decode_read_run_end_hooks_answer(meta, values)
    )
    if isinstance(ans, (wo.ReadRunEndHooksAnsSubjectNotEnded, wo.ReadStepEndHooksAnsSubjectNotEnded)):
        return SubjectNotEnded()
    runs = tuple(wire_run_id(r.kind, r.id, 'wire.end_hooks') for r in ans.runs)
    return Found(EndHooksStarted(runs=runs))


def decode_history_reply(answered: bool, meta: bytes, values: bytes) -> HistoryReadOutcome:
    if not answered:
        # SAFETY: the call's own decoder gives the narrow reason union of this call.
        return cast('HistoryReadOutcome', not_read(decode_refusal(meta), CallName.HISTORY, lambda r: r))
    ans = wo.decode_read_history_answer(meta, values)
    items: tuple[tuple[datetime, WorkflowRunEvent], ...] = tuple(
        (it.at, decode_workflow_run_event_raw(it.notice)) for it in ans.items
    )
    nxt = None if ans.next is None else PageCursor._from_raw(ans.next)
    return Found(Page(items, nxt))


def build_wait_call(run: TaskRunRef[Any, Any, Any] | AnyWorkflowRunRef, max_wait: timedelta) -> tuple[bytes, bytes]:
    if isinstance(run, TaskRunRef):
        return wo.encode_wait_task_run(
            wo.WaitTaskRunReq(run=run.id._uuid, expected=_expected_name(run._task_name), max_wait=max_wait)
        )
    return wo.encode_wait_workflow_run(
        wo.WaitWorkflowRunReq(run=run.id._uuid, expected=_expected_name(run._workflow_name), form=form_of_ref(run), max_wait=max_wait)
    )


def decode_wait_reply_run(
    answered: bool, meta: bytes, values: bytes, run: TaskRunRef[Any, Any, Any] | AnyWorkflowRunRef
) -> object:
    if not answered:
        return not_read(decode_refusal(meta), CallName.WAIT, lambda r: r)
    _, ok_tp, error_map, return_encoded = _ref_types(run)
    if isinstance(run, TaskRunRef):
        ans = wo.decode_wait_task_run_answer(meta, values)
        if isinstance(ans, wo.WaitTaskRunAnsTimedOut):
            return StillOpen(state=TaskRunStateCode(ans.last_state))
        return _decode_task_wait_end(ans.end, ok_tp, error_map, return_encoded)
    wf_ans = wo.decode_wait_workflow_run_answer(meta, values)
    if isinstance(wf_ans, wo.WaitWorkflowRunAnsTimedOut):
        return StillOpen(state=WorkflowRunStateCode(wf_ans.state))
    return _decode_workflow_wait_end(wf_ans.detail, ok_tp, error_map, return_encoded)


# SAFETY: `ok_tp` is a Python type expression (the declared result of the task) that the standard library has no type for; `decode_bytes` reads it with `get_origin`, `get_args` and `isinstance` checks. The result is `object` because the declared error type is known only at run time.
def _decode_task_wait_end(
    end: wo.WaitTaskRunAnsEndedEnd,
    ok_tp: object,
    error_map: Mapping[str, type],
    return_encoded: bool,
) -> object:
    match end.outcome:
        case 'COMPLETED':
            if isinstance(end.result, wo.WaitTaskRunAnsEndedEndResultErased):
                return _value_erased(CallName.WAIT)
            if end.result is None:
                raise PerennialDefect('wire.wait', f'core fact missing: the completed task run {end.task_run_id} has no result')
            raw = end.result.value
            return _completed_or_unreadable(decode_bytes(raw, ok_tp, error_map=error_map), CallName.WAIT)
        case 'CANCELLED':
            match end.cause:
                case wo.WaitTaskRunAnsEndedEndCauseCancel(cause=cancel_cause):
                    return cancelled_end(CancelCause(cancel_cause), end.ended_at)
                case (
                    wo.WaitTaskRunAnsEndedEndCauseNoCause()
                    | wo.WaitTaskRunAnsEndedEndCauseBuiltIn()
                    | wo.WaitTaskRunAnsEndedEndCauseStoppedAtStopRequest()
                    | wo.WaitTaskRunAnsEndedEndCauseDeadline()
                    | wo.WaitTaskRunAnsEndedEndCauseDeclaredError()
                ):
                    raise PerennialDefect('wire.wait', f'core fact missing: the cancelled task run {end.task_run_id} has no cancel cause')
                case _:
                    assert_never(end.cause)
        case 'DEADLINE_PASSED':
            match end.cause:
                case wo.WaitTaskRunAnsEndedEndCauseDeadline(cause=deadline_cause):
                    return deadline_passed_end(DeadlineCause(deadline_cause), end.ended_at)
                case (
                    wo.WaitTaskRunAnsEndedEndCauseNoCause()
                    | wo.WaitTaskRunAnsEndedEndCauseBuiltIn()
                    | wo.WaitTaskRunAnsEndedEndCauseCancel()
                    | wo.WaitTaskRunAnsEndedEndCauseStoppedAtStopRequest()
                    | wo.WaitTaskRunAnsEndedEndCauseDeclaredError()
                ):
                    raise PerennialDefect('wire.wait', f'core fact missing: the task run {end.task_run_id} that passed its deadline has no deadline cause')
                case _:
                    assert_never(end.cause)
        case 'FAILED':
            return _failed_task_wait_end(end, error_map, return_encoded)
        case _:
            assert_never(end.outcome)


def _failed_task_wait_end(end: wo.WaitTaskRunAnsEndedEnd, error_map: Mapping[str, type], return_encoded: bool) -> object:
    """The end of a task run that failed: its declared error, the failed outcome that its body returned, or the failure
    of the system. The reason of a failure of the system needs no data, so it is the answer also when its data is erased."""
    match end.cause:
        case wo.WaitTaskRunAnsEndedEndCauseDeclaredError(error=error):
            code = error.code
        case wo.WaitTaskRunAnsEndedEndCauseBuiltIn(code=built_in):
            if built_in != BuiltInCode.FAILED_OUTCOME_RETURNED.value:
                return system_failure_end(BuiltInCode(built_in), end.error_message, end.ended_at)
            code = built_in
        case (
            wo.WaitTaskRunAnsEndedEndCauseNoCause()
            | wo.WaitTaskRunAnsEndedEndCauseCancel()
            | wo.WaitTaskRunAnsEndedEndCauseStoppedAtStopRequest()
            | wo.WaitTaskRunAnsEndedEndCauseDeadline()
        ):
            raise PerennialDefect('wire.wait', f'core fact missing: the failed task run {end.task_run_id} has neither a declared error nor a built-in code')
        case _:
            assert_never(end.cause)
    if isinstance(end.error_data, wo.WaitTaskRunAnsEndedEndErrorDataErased):
        return _value_erased(CallName.WAIT)
    return _outcome_or_unreadable(
        decode_error_outcome(
            code,
            end.error_message,
            None if end.error_data is None else end.error_data.value,
            error_map,
            ended_at=end.ended_at,
            return_encoded=return_encoded,
        ),
        CallName.WAIT,
    )


# SAFETY: `ok_tp` is a Python type expression (the declared result of the workflow) that the standard library has no type for; `decode_bytes` reads it with `get_origin`, `get_args` and `isinstance` checks. The result is `object` because the declared error type is known only at run time.
def _decode_workflow_wait_end(
    detail: wo.WaitWorkflowRunAnsEndedDetail,
    ok_tp: object,
    error_map: Mapping[str, type],
    return_encoded: bool,
) -> object:
    run = detail.run
    if run.ended_at is None:
        raise PerennialDefect('wire.wait', f'core fact missing: the ended workflow run {run.workflow_run_id} has no end time')
    end = detail.end
    if end is None:
        raise PerennialDefect('wire.wait', f'core fact missing: the ended workflow run {run.workflow_run_id} has no end')
    match end:
        case wo.WaitWorkflowRunAnsEndedDetailEndCompleted(value=val):
            if isinstance(val, wo.WaitWorkflowRunAnsEndedDetailEndCompletedValueErased):
                return _value_erased(CallName.WAIT)
            if val is None:
                raise PerennialDefect('wire.wait', f'core fact missing: the completed workflow run {run.workflow_run_id} has no value')
            raw = val.value
            return _completed_or_unreadable(decode_bytes(raw, ok_tp, error_map=error_map), CallName.WAIT)
        case wo.WaitWorkflowRunAnsEndedDetailEndFailed(code=code, message=msg, data=data, ended_at=at):
            if isinstance(data, wo.WaitWorkflowRunAnsEndedDetailEndFailedDataErased):
                return _value_erased(CallName.WAIT)
            data_bytes = None if data is None else data.value
            return _outcome_or_unreadable(
                decode_error_outcome(code, msg, data_bytes, error_map, ended_at=at, return_encoded=return_encoded),
                CallName.WAIT,
            )
        case wo.WaitWorkflowRunAnsEndedDetailEndSystemFailure(code=sf_code, message=msg, ended_at=at):
            match sf_code:
                case wo.WaitWorkflowRunAnsEndedDetailEndSystemFailureCodeBuiltIn(code=built_in):
                    return system_failure_end(BuiltInCode(built_in), msg, at)
                case wo.WaitWorkflowRunAnsEndedDetailEndSystemFailureCodeWorkflowFailureCause(cause=failure_cause):
                    return system_failure_end(WorkflowFailureCause(failure_cause), msg, at)
                case _:
                    assert_never(sf_code)
        case wo.WaitWorkflowRunAnsEndedDetailEndCancelled(cause=c, ended_at=at):
            return cancelled_end(CancelCause(c), at)
        case wo.WaitWorkflowRunAnsEndedDetailEndDeadlinePassed(cause=c, ended_at=at):
            return deadline_passed_end(DeadlineCause(c), at)
        case wo.WaitWorkflowRunAnsEndedDetailEndEndJoinNotMet(not_completed=nc, total=tot, ended_at=at):
            return end_join_not_met_end(nc, tot, at)
        case wo.WaitWorkflowRunAnsEndedDetailEndEndJoinNotMetErased():
            return _value_erased(CallName.WAIT)
        case _:
            assert_never(end)


def build_wait_change_call(
    run: AnyWorkflowRunRef, *, after: ChangeToken | None, max_wait: timedelta
) -> tuple[bytes, bytes]:
    if after is None:
        return wo.encode_wait_change(
            wo.WaitChangeReq(run=run.id._uuid, expected=_expected_name(run._workflow_name), form=form_of_ref(run), max_wait=max_wait)
        )
    return wo.encode_wait_change_after(
        wo.WaitChangeAfterReq(
            run=run.id._uuid,
            expected=_expected_name(run._workflow_name),
            form=form_of_ref(run),
            after=after.to_text(),
            max_wait=max_wait,
        )
    )


def decode_wait_change_reply(answered: bool, meta: bytes, values: bytes, has_after: bool) -> ChangeWaitOutcome:
    if not answered:
        # SAFETY: the call's own decoder gives the narrow reason union of this call.
        return cast('ChangeWaitOutcome', not_read(decode_refusal(meta), CallName.WAIT_CHANGE, lambda r: r))
    ans: wo.WaitChangeAns | wo.WaitChangeAfterAns = (
        wo.decode_wait_change_after_answer(meta, values)
        if has_after
        else wo.decode_wait_change_answer(meta, values)
    )
    if isinstance(ans, (wo.WaitChangeAnsTimedOut, wo.WaitChangeAfterAnsTimedOut)):
        return NoChangeYet(state=WorkflowRunStateCode(ans.state))
    wf_state = decode_wf_state_record(ans.value, CallName.WAIT_CHANGE)
    return Seen(wf_state, ChangeToken._from_raw(ans.token), ans.skipped)


def build_wait_published_call(
    run: TaskRunRef[Any, Any, Any] | AnyWorkflowRunRef,
    published: PublishedValue[Any],
    *,
    after: ChangeToken | None,
    max_wait: timedelta,
) -> tuple[bytes, bytes]:
    if isinstance(run, TaskRunRef):
        if after is None:
            return wo.encode_wait_task_published(
                wo.WaitTaskPublishedReq(
                    run=run.id._uuid, expected=_expected_name(run._task_name), value=published.name, max_wait=max_wait
                )
            )
        return wo.encode_wait_task_published_after(
            wo.WaitTaskPublishedAfterReq(
                run=run.id._uuid,
                expected=_expected_name(run._task_name),
                value=published.name,
                after=after.to_text(),
                max_wait=max_wait,
            )
        )
    if after is None:
        return wo.encode_wait_workflow_published(
            wo.WaitWorkflowPublishedReq(
                run=run.id._uuid, expected=_expected_name(run._workflow_name), form=form_of_ref(run), value=published.name, max_wait=max_wait
            )
        )
    return wo.encode_wait_workflow_published_after(
        wo.WaitWorkflowPublishedAfterReq(
            run=run.id._uuid,
            expected=_expected_name(run._workflow_name),
            form=form_of_ref(run),
            value=published.name,
            after=after.to_text(),
            max_wait=max_wait,
        )
    )


def decode_wait_published_reply[V](
    answered: bool,
    meta: bytes,
    values: bytes,
    run: TaskRunRef[Any, Any, Any] | AnyWorkflowRunRef,
    published: PublishedValue[V],
    has_after: bool,
) -> PublishedWaitOutcome[V, TaskRunStateCode] | PublishedWaitOutcome[V, WorkflowRunStateCode]:
    if not answered:
        # SAFETY: the call's own decoder gives the narrow reason union of this call.
        return cast(
            'PublishedWaitOutcome[V, TaskRunStateCode] | PublishedWaitOutcome[V, WorkflowRunStateCode]',
            not_read(decode_refusal(meta), CallName.WAIT_PUBLISHED, lambda r: r),
        )
    if isinstance(run, TaskRunRef):
        t_ans: wo.WaitTaskPublishedAns | wo.WaitTaskPublishedAfterAns = (
            wo.decode_wait_task_published_after_answer(meta, values)
            if has_after
            else wo.decode_wait_task_published_answer(meta, values)
        )
        if isinstance(t_ans, (wo.WaitTaskPublishedAnsNoMoreValues, wo.WaitTaskPublishedAfterAnsNoMoreValues)):
            return NoMoreValues(end=run_end_kind_of(t_ans.end, 'wire.task_published'))
        if isinstance(t_ans, (wo.WaitTaskPublishedAnsTimedOut, wo.WaitTaskPublishedAfterAnsTimedOut)):
            return NoNewValueYet(state=TaskRunStateCode(t_ans.last_state))
        stored = _decoded_or_unreadable(decode_bytes(t_ans.value, published._value_type), CallName.WAIT_PUBLISHED)
        if isinstance(stored, NotRead):
            # SAFETY: the stored-value failure is `RUN_VALUE_UNREADABLE`, a deploy code of `PublishedWaitDeploy`.
            return cast('PublishedWaitOutcome[V, TaskRunStateCode]', stored)
        # SAFETY: the stored value decoded with the declared value type of `published`.
        return Seen(cast('V', stored.value), ChangeToken._from_raw(t_ans.token), t_ans.skipped)
    w_ans: wo.WaitWorkflowPublishedAns | wo.WaitWorkflowPublishedAfterAns = (
        wo.decode_wait_workflow_published_after_answer(meta, values)
        if has_after
        else wo.decode_wait_workflow_published_answer(meta, values)
    )
    if isinstance(w_ans, (wo.WaitWorkflowPublishedAnsNoMoreValues, wo.WaitWorkflowPublishedAfterAnsNoMoreValues)):
        return NoMoreValues(end=run_end_kind_of(w_ans.end, 'wire.workflow_published'))
    if isinstance(w_ans, (wo.WaitWorkflowPublishedAnsTimedOut, wo.WaitWorkflowPublishedAfterAnsTimedOut)):
        return NoNewValueYet(state=WorkflowRunStateCode(w_ans.state))
    stored_w = _decoded_or_unreadable(decode_bytes(w_ans.value, published._value_type), CallName.WAIT_PUBLISHED)
    if isinstance(stored_w, NotRead):
        # SAFETY: the stored-value failure is `RUN_VALUE_UNREADABLE`, a deploy code of `PublishedWaitDeploy`.
        return cast('PublishedWaitOutcome[V, WorkflowRunStateCode]', stored_w)
    # SAFETY: the stored value decoded with the declared value type of `published`.
    return Seen(cast('V', stored_w.value), ChangeToken._from_raw(w_ans.token), w_ans.skipped)


def required_dedup_digest(sent: SignalAwaitingReply[Any], subject: str) -> uuid.UUID:
    """Return the dedup digest of a sent signal; a missing digest is a defect of the call that produced `sent`."""
    if sent._dedup_digest is None:
        raise PerennialDefect(
            subject,
            'the signal send answer carried no dedup digest; the core must give the digest of every signal that awaits a reply',
        )
    return sent._dedup_digest


def build_wait_signal_reply_call(sent: SignalAwaitingReply[Any], max_wait: timedelta) -> tuple[bytes, bytes]:
    req = wo.WaitReplyReq(
        sent=wo.WaitReplyReqSent(
            receiver=wo.WaitReplyReqSentReceiver(
                workflow_run_id=sent.run_id._uuid,
                retention_class_id=sent._retention_class_id,
            ),
            dedup_digest=required_dedup_digest(sent, 'wire.wait_signal_reply'),
        ),
        max_wait=max_wait,
    )
    return wo.encode_wait_reply(req)


def decode_wait_signal_reply[R](answered: bool, meta: bytes, values: bytes, sent: SignalAwaitingReply[R]) -> ReplyWaitOutcome[R]:
    if not answered:
        # SAFETY: the call's own decoder gives the narrow reason union of this call.
        return cast('ReplyWaitOutcome[R]', not_read(decode_refusal(meta), CallName.WAIT_REPLY, lambda r: r))
    ans = wo.decode_wait_reply_answer(meta, values)
    match ans:
        case wo.WaitReplyAnsReplied(value=value):
            reply = _decoded_or_unreadable(decode_bytes(value, sent._reply_type_hint), CallName.WAIT_REPLY)
            if isinstance(reply, NotRead):
                # SAFETY: the stored-value failure is `RUN_VALUE_UNREADABLE`, a deploy code of `ReplyWaitDeploy`.
                return cast('ReplyWaitOutcome[R]', reply)
            # SAFETY: the reply decoded with the declared reply type of `sent`.
            return Replied(cast('R', reply.value))
        case wo.WaitReplyAnsNotComing(cause=cause, receiver_end=end):
            return ReplyNotComing(cause=ReplyNotComingCause(cause), receiver_end=run_end_kind_of(end, 'wire.reply_not_coming'))
        case wo.WaitReplyAnsTimedOut(receiver_state=state):
            return StillOpen(state=WorkflowRunStateCode(state))
        case _:
            assert_never(ans)


def build_wait_output_call(
    run: TaskRunRef[Any, Any, Any], *, after: OutputPosition | None, max_wait: timedelta
) -> tuple[bytes, bytes]:
    after_wire = None if after is None else wo.WaitOutputReqAfter(attempt=after.attempt, number=after.number)
    return wo.encode_wait_output(
        wo.WaitOutputReq(run=run.id._uuid, expected=_expected_name(run._task_name), after=after_wire, max_wait=max_wait)
    )


def decode_wait_output_reply(answered: bool, meta: bytes, values: bytes) -> OutputWaitOutcome:
    if not answered:
        # SAFETY: the call's own decoder gives the narrow reason union of this call.
        return cast('OutputWaitOutcome', not_read(decode_refusal(meta), CallName.WAIT_OUTPUT, lambda r: r))
    ans = wo.decode_wait_output_answer(meta, values)
    if isinstance(ans, wo.WaitOutputAnsTimedOut):
        return NoOutputYet(state=TaskRunStateCode(ans.last_state))
    if isinstance(ans, wo.WaitOutputAnsDone):
        return OutputDone(end=run_end_kind_of(ans.end.outcome, 'wire.output'))
    if isinstance(ans, wo.WaitOutputAnsCut):
        return OutputCut(position=OutputPosition(attempt=ans.attempt, number=ans.seq))
    chunks: list[OutputChunk] = []
    for item in ans.chunks:
        match item.data:
            case wo.WaitOutputAnsChunksChunksItemDataErased():
                return _value_erased(CallName.WAIT_OUTPUT)
            case wo.WaitOutputAnsChunksChunksItemDataDecoded(bytes=data):
                chunks.append(OutputChunk(number=item.seq, data=data))
            case wo.WaitOutputAnsChunksChunksItemDataEndMarker():
                # The core answers the marker as `WaitOutputAnsCut`, never as a chunk.
                continue
            case _:
                assert_never(item.data)
    return OutputRead(attempt=ans.attempt, chunks=tuple(chunks))


# --- Commands


def decode_command_applied_reply(
    answered: bool, meta: bytes, values: bytes, decode_fn: Callable[[bytes, bytes], object]
) -> Applied | AlreadyInTargetState | NotApplied[Never] | MaybeApplied:
    """`Applied`, `AlreadyInTargetState` or the failed outcome of a command. The caller's outcome alias narrows the
    refusal reason to the reasons of its call; the shared result keeps the command outcome variants."""
    if not answered:
        # SAFETY: `WriteVerb.APPLY` builds only `NotApplied` or `MaybeApplied`; the caller's outcome alias narrows its reason.
        return cast(
            'NotApplied[Never] | MaybeApplied',
            failed_write(decode_refusal(meta), WriteVerb.APPLY, decoder=lambda r: r),
        )
    ans = decode_fn(meta, values)
    name = type(ans).__name__
    if name.endswith('AnsAlreadyInTargetState'):
        return AlreadyInTargetState()
    if name.endswith('AnsApplied'):
        applied_at = getattr(ans, 'applied_at', None)
        if not isinstance(applied_at, datetime):
            raise PerennialDefect('wire.command', f'core fact missing: the applied command answer {name} has no applied_at')
        return Applied(applied_at=applied_at)
    raise PerennialDefect(
        'wire.command', f'core fact broken: the command answer {name} is neither applied nor already in target state'
    )


def decode_schedule_changed_reply(
    answered: bool,
    meta: bytes,
    values: bytes,
    decode_fn: Callable[[bytes, bytes], wo.ChangeScheduleAns | wo.RemoveScheduleAns],
) -> Applied | NotApplied[Never] | MaybeApplied:
    """`Applied` or the failed outcome of a change or a removal of a schedule. The caller's outcome alias narrows the
    refusal reason to the reasons of its call."""
    if not answered:
        # SAFETY: `WriteVerb.APPLY` builds only `NotApplied` or `MaybeApplied`; the caller's outcome alias narrows its reason.
        return cast(
            'NotApplied[Never] | MaybeApplied',
            failed_write(decode_refusal(meta), WriteVerb.APPLY, decoder=lambda r: r),
        )
    return Applied(applied_at=decode_fn(meta, values).applied_at)


def decode_request_end_reply(answered: bool, meta: bytes, values: bytes) -> RequestEndOutcome:
    if not answered:
        # SAFETY: the call's own decoder gives the narrow reason union of this call.
        return cast('RequestEndOutcome', failed_write(decode_refusal(meta), WriteVerb.APPLY, decoder=lambda r: r))
    ans = wo.decode_request_workflow_end_answer(meta, values)
    if ans.earlier_request_kept:
        return EarlierEndRequestKept(window_ends_at=ans.window_ends_at)
    return EndRequestRecorded(window_ends_at=ans.window_ends_at)


def decode_move_to_version_reply(answered: bool, meta: bytes, values: bytes) -> VersionMoveOutcome:
    if not answered:
        # SAFETY: the call's own decoder gives the narrow reason union of this call.
        return cast('VersionMoveOutcome', failed_write(decode_refusal(meta), WriteVerb.APPLY, decoder=lambda r: r))
    ans = wo.decode_move_workflow_to_version_answer(meta, values)
    return VersionMoveRecorded(version=ans.version)


# --- Schedules / Queues / Limits / Feed / Ops


# SAFETY: `input_val` is the user value that the schedule stores as its input: `_encoded` checks it, and a value that cannot cross the wire or does not read back as the input type of the target gives `InvalidCall(INPUT_REFUSED)`.
def build_schedule_create_or_change_call(
    *,
    is_change: bool,
    name: str,
    target: Task[Any, Any, Any] | WorkflowDefinition,
    input_val: object,
    pattern: SchedulePattern,
    timezone_val: ZoneInfo,
    catch_up: int,
    reason: str,
    retention: Retention | None,
    priority: int | None,
    start_within: timedelta | None,
) -> tuple[bytes, bytes] | InvalidCall:
    from perennial._definitions import Task, explicit_retention

    call = CallName.CHANGE_SCHEDULE if is_change else CallName.CREATE_SCHEDULE
    zone_key = zone_key_of(timezone_val)
    if zone_key is None:
        return InvalidCall(
            code=InvalidCallCode.TIME_ZONE_MISSING,
            field='timezone',
            subject=ReasonSubject(call=call, target=None),
            detail=f'the time zone {timezone_val!r} has no IANA name; pass a ZoneInfo such as ZoneInfo("UTC")',
        )
    plain_input = _encoded(input_val, call, 'input', declared=target._input_type)
    if isinstance(plain_input, InvalidCall):
        return plain_input
    ret = retention if retention is not None else explicit_retention(target._retention)
    if not is_change:
        t_wire: wo.CreateScheduleReqTarget = (
            wo.CreateScheduleReqTargetTask(name=target.name, priority=priority, deadline_after=start_within)
            if isinstance(target, Task)
            else wo.CreateScheduleReqTargetWorkflow(name=target.name, version=target.version)
        )
        r_wire: wo.CreateScheduleReqRetention | None = (
            None
            if ret is None
            else (
                wo.CreateScheduleReqRetentionForever()
                if ret._days is None
                else wo.CreateScheduleReqRetentionDays(count=ret._days)
            )
        )
        return wo.encode_create_schedule(
            wo.CreateScheduleReq(
                name=name,
                target=t_wire,
                input=plain_input,
                pattern=pattern._document,
                timezone=zone_key,
                catch_up=catch_up,
                retention=r_wire,
                reason=reason,
            )
        )
    ct_wire: wo.ChangeScheduleReqTarget = (
        wo.ChangeScheduleReqTargetTask(name=target.name, priority=priority, deadline_after=start_within)
        if isinstance(target, Task)
        else wo.ChangeScheduleReqTargetWorkflow(name=target.name, version=target.version)
    )
    cr_wire: wo.ChangeScheduleReqRetention | None = (
        None
        if ret is None
        else (
            wo.ChangeScheduleReqRetentionForever()
            if ret._days is None
            else wo.ChangeScheduleReqRetentionDays(count=ret._days)
        )
    )
    return wo.encode_change_schedule(
        wo.ChangeScheduleReq(
            name=name,
            target=ct_wire,
            input=plain_input,
            pattern=pattern._document,
            timezone=zone_key,
            catch_up=catch_up,
            retention=cr_wire,
            reason=reason,
        )
    )


def decode_create_schedule_reply(answered: bool, meta: bytes, values: bytes, name: str) -> ScheduleCreateOutcome:
    if not answered:
        refusal = decode_refusal(meta)
        if isinstance(refusal, ScheduleNameTakenWire):
            return ScheduleNameTaken()
        # SAFETY: the call's own decoder gives the narrow reason union of this call.
        return cast('ScheduleCreateOutcome', failed_write(refusal, WriteVerb.CREATE_SCHEDULE, decoder=lambda r: r))
    ans = wo.decode_create_schedule_answer(meta, values)
    match ans:
        case wo.CreateScheduleAnsCreated():
            return ScheduleCreated(name=name, first_fire_at=ans.first_fire_at)
        case wo.CreateScheduleAnsAlreadyCreated():
            return ScheduleAlreadyCreated(name=name, next_fire_at=ans.next_fire_at)


def _fired_run_ref(ans: wo.FireScheduleAns) -> AnyRunRef:
    match ans.target:
        case wo.FireScheduleAnsTargetTask() as target:
            if ans.run.kind != 'task':
                raise PerennialDefect(
                    'schedules.fire',
                    f'the core answered a {ans.run.kind} run id for the task target {target.name!r}',
                )
            return TaskRunRef(TaskRunId._from_uuid(ans.run.id), target.name, None)
        case wo.FireScheduleAnsTargetDurableFunction() as target:
            if ans.run.kind != 'workflow':
                raise PerennialDefect(
                    'schedules.fire',
                    f'the core answered a {ans.run.kind} run id for the durable function target {target.name!r}',
                )
            return DurableRunRef(WorkflowRunId._from_uuid(ans.run.id), target.name, target.version, None)
        case wo.FireScheduleAnsTargetGraph() as target:
            if ans.run.kind != 'workflow':
                raise PerennialDefect(
                    'schedules.fire',
                    f'the core answered a {ans.run.kind} run id for the graph target {target.name!r}',
                )
            return GraphRunRef(WorkflowRunId._from_uuid(ans.run.id), target.name, target.version, None)
    raise PerennialDefect('schedules.fire', f'the core answered an unknown fire target {type(ans.target).__name__}')


def decode_fire_schedule_reply(answered: bool, meta: bytes, values: bytes) -> ScheduleFireOutcome:
    if not answered:
        # SAFETY: the call's own decoder gives the narrow reason union of this call.
        return cast('ScheduleFireOutcome', failed_write(decode_refusal(meta), WriteVerb.FIRE_SCHEDULE, decoder=lambda r: r))
    ans = wo.decode_fire_schedule_answer(meta, values)
    run = _fired_run_ref(ans)
    if ans.already_fired:
        return AlreadyFired(run=run, fire_time=ans.fire_time)
    return Fired(run=run, fire_time=ans.fire_time, skipped_before=ans.skipped_before)


def decode_schedule_state_reply(answered: bool, meta: bytes, values: bytes) -> ScheduleReadOutcome:
    if not answered:
        # SAFETY: the call's own decoder gives the narrow reason union of this call.
        return cast('ScheduleReadOutcome', not_read(decode_refusal(meta), CallName.SCHEDULE_STATE, lambda r: r))
    ans = wo.decode_read_schedule_state_answer(meta, values)
    return Found(
        ScheduleState(
            state=ScheduleStateCode(ans.state),
            owner=ScheduleOwner(ans.owner),
            target=ans.target,
            next_fire_at=ans.next_fire_at,
        )
    )


def decode_schedule_fires_reply(answered: bool, meta: bytes, values: bytes) -> ScheduleFiresReadOutcome:
    if not answered:
        # SAFETY: the call's own decoder gives the narrow reason union of this call.
        return cast('ScheduleFiresReadOutcome', not_read(decode_refusal(meta), CallName.SCHEDULE_FIRES, lambda r: r))
    ans = wo.decode_list_schedule_fires_answer(meta, values)
    out: list[Fire] = []
    for entry in ans.entries:
        at = entry.fire_time
        match entry.kind:
            case wo.ListScheduleFiresAnsEntriesItemKindFiredTaskRun(task_run_id=run, skipped_before=skipped):
                out.append(FiredRun(fire_time=at, run_id=TaskRunId._from_uuid(run), skipped_before=skipped))
            case wo.ListScheduleFiresAnsEntriesItemKindFiredWorkflowRun(workflow_run_id=run, skipped_before=skipped):
                out.append(FiredRun(fire_time=at, run_id=WorkflowRunId._from_uuid(run), skipped_before=skipped))
            case wo.ListScheduleFiresAnsEntriesItemKindRefused(cause=cause, skipped_before=skipped):
                out.append(FireRefused(fire_time=at, code=FireRefusalCode(cause), skipped_before=skipped))
            case _:
                assert_never(entry.kind)
    nxt = None if ans.next_cursor is None else PageCursor._from_raw(ans.next_cursor)
    return Found(Page(tuple(out), nxt))


def decode_queue_state_reply(answered: bool, meta: bytes, values: bytes) -> QueueReadOutcome:
    if not answered:
        # SAFETY: the call's own decoder gives the narrow reason union of this call.
        return cast('QueueReadOutcome', not_read(decode_refusal(meta), CallName.QUEUE_STATE, lambda r: r))
    ans = wo.decode_read_queue_state_answer(meta, values)
    match ans.state:
        case wo.ReadQueueStateAnsStateClaiming():
            state = QueueStateCode.CLAIMING
        case wo.ReadQueueStateAnsStatePaused():
            state = QueueStateCode.PAUSED
        case _:
            assert_never(ans.state)
    return Found(QueueState(state=state, waiting=ans.waiting, claimed=ans.claimed))


def decode_task_state_reply(answered: bool, meta: bytes, values: bytes) -> TaskStateReadOutcome:
    if not answered:
        # SAFETY: the call's own decoder gives the narrow reason union of this call.
        return cast('TaskStateReadOutcome', not_read(decode_refusal(meta), CallName.TASK_STATE, lambda r: r))
    ans = wo.decode_read_task_placement_answer(meta, values)
    match ans.state:
        case wo.ReadTaskPlacementAnsStateSharesProcess():
            return Found(SharesProcess())
        case wo.ReadTaskPlacementAnsStateOnTest(runs_left=runs_left, since=since):
            return Found(OnTest(runs_left=runs_left, since=since))
        case wo.ReadTaskPlacementAnsStateRunsAlone(cause=cause, since=since, runs_without_crash=runs):
            return Found(RunsAlone(cause=_runs_alone_cause(cause), since=since, runs_without_crash=runs))
        case _:
            assert_never(ans.state)


def _runs_alone_cause(cause: wo.ReadTaskPlacementAnsStateRunsAloneCause) -> RunsAloneCause:
    match cause:
        case wo.ReadTaskPlacementAnsStateRunsAloneCauseCrashedAlone(task_run=run):
            return CrashedAlone(TaskRunId._from_uuid(run))
        case wo.ReadTaskPlacementAnsStateRunsAloneCauseBlockedEventLoop(task_run=run):
            return BlockedEventLoop(TaskRunId._from_uuid(run))
        case wo.ReadTaskPlacementAnsStateRunsAloneCauseStuck(task_run=run):
            return Stuck(TaskRunId._from_uuid(run))
        case wo.ReadTaskPlacementAnsStateRunsAloneCausePassedMemoryLimitAlone(task_run=run):
            return PassedMemoryLimitAlone(TaskRunId._from_uuid(run))
        case wo.ReadTaskPlacementAnsStateRunsAloneCauseSetByOperator(reason=reason):
            return SetByOperator(reason)
        case _:
            assert_never(cause)


def decode_set_max_open_reply(answered: bool, meta: bytes, values: bytes) -> LimitSetMaxOpenOutcome:
    if not answered:
        # SAFETY: the call's own decoder gives the narrow reason union of this call.
        return cast('LimitSetMaxOpenOutcome', failed_write(decode_refusal(meta), WriteVerb.APPLY, decoder=lambda r: r))
    ans = wo.decode_set_max_open_answer(meta, values)
    return MaxOpenChanged(max_open=ans.max_open, holders_above=ans.holders_above)


def decode_limit_state_reply(answered: bool, meta: bytes, values: bytes) -> LimitReadOutcome:
    if not answered:
        # SAFETY: the call's own decoder gives the narrow reason union of this call.
        return cast('LimitReadOutcome', not_read(decode_refusal(meta), CallName.LIMIT_STATE, lambda r: r))
    ans = wo.decode_read_limit_state_answer(meta, values)
    return Found(RunLimitState(max_open=ans.max_open, initial_max_open=ans.initial_max_open, when_full=WhenFull(ans.when_full)))


def build_list_limit_runs_call(
    name: str,
    *,
    role: Literal[LimitPlace.HOLDS_PLACE, LimitPlace.WAITS_FOR_PLACE] | None,
    key: str | int | TaskRunId | WorkflowRunId | CreatedByNoRun | None,
    page_size: int,
    after: PageCursor | None,
) -> tuple[bytes, bytes]:
    wire_key: wo.ListLimitRunsReqKey
    if key is None:
        wire_key = wo.ListLimitRunsReqKeyEveryKey()
    elif isinstance(key, CreatedByNoRun):
        wire_key = wo.ListLimitRunsReqKeyCreatedByNoRun()
    elif isinstance(key, TaskRunId):
        wire_key = wo.ListLimitRunsReqKeyCreatingRun(
            run=wo.ListLimitRunsReqKeyCreatingRunRun(kind='task', id=key._uuid)
        )
    elif isinstance(key, WorkflowRunId):
        wire_key = wo.ListLimitRunsReqKeyCreatingRun(
            run=wo.ListLimitRunsReqKeyCreatingRunRun(kind='workflow', id=key._uuid)
        )
    else:
        encoded_key = encode_value(key)
        if isinstance(encoded_key, Err):
            raise PerennialDefect(
                'limits.list_runs',
                f'the key cannot cross the wire ({encoded_key.error.message}); a text that UTF-8 cannot encode is refused first',
            )
        wire_key = wo.ListLimitRunsReqKeyInputValue(value=encoded_key.value)
    wire_role: Literal['HOLDS_PLACE', 'WAITS_FOR_PLACE'] | None = None if role is None else role.value
    return wo.encode_list_limit_runs(
        wo.ListLimitRunsReq(
            name=name,
            key=wire_key,
            role=wire_role,
            page_size=page_size,
            after=None if after is None else after.to_text(),
        )
    )


# SAFETY: `item` is a run summary of one of several answers, one generated class in each answer (`wire_ops`); the function reads only attributes that all of them declare.
def _decode_run_summary(item: Any) -> RunSummary:
    """One run of a list. The core gives the form of the run, so the list also shows a run whose workflow the app does
    not define."""
    match item.run.kind:
        case 'task':
            return TaskRunSummary(
                run_id=TaskRunId._from_uuid(item.run.id),
                form=RunForm.TASK,
                name=item.name,
                state=task_status_of(TaskRunStateCode(item.state.state), item.end, 'wire.run_summary'),
                sent_at=item.sent_at,
            )
        case 'workflow':
            form = RunForm(item.form)
            if form is RunForm.TASK:
                raise PerennialDefect('wire.run_summary', 'core fact broken: the form of a listed workflow run is TASK')
            if item.workflow_version is None:
                raise PerennialDefect('wire.run_summary', 'core fact missing: a workflow run of a list has no version')
            return WorkflowRunSummary(
                run_id=WorkflowRunId._from_uuid(item.run.id),
                form=form,
                name=item.name,
                workflow_version=item.workflow_version,
                state=workflow_status_of(
                    WorkflowRunStateCode(item.state.state),
                    run=item.run.id,
                    quarantine=item.quarantine,
                    pause_reason=item.pause_reason,
                    end_kind=item.end,
                    subject='wire.run_summary',
                ),
                sent_at=item.sent_at,
            )
        case other:
            raise PerennialDefect('wire.run_summary', f'core fact broken: the run kind {other!r} is neither task nor workflow')


def _parse_feed_pos_trusted(text: str) -> FeedPosition:
    parsed = FeedPosition.parse(text)
    if isinstance(parsed, Ok):
        return parsed.value
    raise PerennialDefect('wire.feed_position', f'core returned unparseable feed position {text!r}')


def decode_list_limit_runs_reply(answered: bool, meta: bytes, values: bytes) -> LimitRunsReadOutcome:
    if not answered:
        # SAFETY: the call's own decoder gives the narrow reason union of this call.
        return cast('LimitRunsReadOutcome', not_read(decode_refusal(meta), CallName.LIMIT_RUNS, lambda r: r))
    ans = wo.decode_list_limit_runs_answer(meta, values)
    items = tuple(_decode_run_summary(r.summary) for r in ans.runs)
    nxt = None if ans.next is None else PageCursor._from_raw(ans.next)
    return Found(RunPage(items, nxt, _parse_feed_pos_trusted(ans.position)))


def build_register_feed_call(name: str, *, start: FeedStart | FeedPosition, max_lag: timedelta) -> tuple[bytes, bytes]:
    wire_start: wo.RegisterFeedReaderReqStart
    if start is FeedStart.NOW:
        wire_start = wo.RegisterFeedReaderReqStartNow()
    elif start is FeedStart.OLDEST:
        wire_start = wo.RegisterFeedReaderReqStartOldest()
    else:
        wire_start = wo.RegisterFeedReaderReqStartAfter(position=start.to_text())
    return wo.encode_register_feed_reader(wo.RegisterFeedReaderReq(name=name, start=wire_start, max_lag=max_lag))


def decode_register_feed_reply(answered: bool, meta: bytes, values: bytes) -> FeedRegisterOutcome:
    if not answered:
        # SAFETY: the call's own decoder gives the narrow reason union of this call.
        return cast('FeedRegisterOutcome', failed_write(decode_refusal(meta), WriteVerb.REGISTER_READER, decoder=lambda r: r))
    ans = wo.decode_register_feed_reader_answer(meta, values)
    position = _parse_feed_pos_trusted(ans.position)
    if ans.already_registered:
        return ReaderAlreadyRegistered(position=position)
    return ReaderRegistered(position=position)


def decode_unregister_feed_reply(answered: bool, meta: bytes, values: bytes) -> FeedUnregisterOutcome:
    if not answered:
        # SAFETY: the call's own decoder gives the narrow reason union of this call.
        return cast('FeedUnregisterOutcome', failed_write(decode_refusal(meta), WriteVerb.REMOVE, decoder=lambda r: r))
    ans = wo.decode_unregister_feed_reader_answer(meta, values)
    if ans.already_absent:
        return ReaderAlreadyAbsent()
    return ReaderRemoved()


def decode_read_feed_reply(answered: bool, meta: bytes, values: bytes) -> FeedReadOutcome:
    if not answered:
        refusal = decode_refusal(meta)
        if isinstance(refusal, (LostWriteWire, CallAgainWire)):
            # SAFETY: the call's own decoder gives the narrow reason union of this call.
            return cast('FeedReadOutcome', failed_write(refusal, WriteVerb.FEED_READ, decoder=lambda r: r))
        # SAFETY: the call's own decoder gives the narrow reason union of this call.
        return cast('FeedReadOutcome', not_read(refusal, CallName.READ_FEED, lambda r: r))
    ans = wo.decode_read_feed_answer(meta, values)
    if isinstance(ans, wo.ReadFeedAnsEmpty):
        return FeedEmpty(position=_parse_feed_pos_trusted(ans.position))
    events: tuple[EventAtPosition[FeedEvent], ...] = tuple(
        EventAtPosition(decode_feed_event_raw(it.notice), _parse_feed_pos_trusted(it.position), it.at)
        for it in ans.events
    )
    return FeedWindow(events=events, last_position=_parse_feed_pos_trusted(ans.last_position))


def decode_feed_position_reply(answered: bool, meta: bytes, values: bytes) -> FeedPositionOutcome:
    if not answered:
        # SAFETY: the call's own decoder gives the narrow reason union of this call.
        return cast('FeedPositionOutcome', not_read(decode_refusal(meta), CallName.FEED_POSITION, lambda r: r))
    return Found(_parse_feed_pos_trusted(wo.decode_read_feed_position_answer(meta, values)))


type _FilterTarget = (
    wo.ListRunsReqFilterOpenTaskRunsTarget | wo.ListRunsReqFilterEndedWorkflowRunsTarget
)


def _name_of_target(target: _FilterTarget) -> str | None:
    """The name of the task or the workflow that a filter names; `None` for a filter of every one. Pure."""
    match target:
        case (
            wo.ListRunsReqFilterOpenTaskRunsTargetTask(name=name)
            | wo.ListRunsReqFilterEndedWorkflowRunsTargetAllVersions(name=name)
            | wo.ListRunsReqFilterEndedWorkflowRunsTargetOneVersion(name=name)
        ):
            return name
        case (
            wo.ListRunsReqFilterOpenTaskRunsTargetEveryTask()
            | wo.ListRunsReqFilterEndedWorkflowRunsTargetEveryWorkflow()
        ):
            return None
        case _:
            assert_never(target)


def _refused_filter(wire_filter: wo.ListRunsReqFilter) -> InvalidCall | None:
    """The refusal of a filter whose name UTF-8 cannot encode, or whose `before` has no time zone; `None` for a filter that
    the wire encoder takes. Pure."""
    match wire_filter:
        case (
            wo.ListRunsReqFilterOpenTaskRuns()
            | wo.ListRunsReqFilterEndedTaskRuns()
            | wo.ListRunsReqFilterOpenWorkflowRuns()
            | wo.ListRunsReqFilterEndedWorkflowRuns()
            | wo.ListRunsReqFilterQuarantinedWorkflowRuns()
        ):
            return text_refusal(
                CallName.LIST_RUNS, 'filter', _name_of_target(wire_filter.target)
            ) or zone_missing_refusal(CallName.LIST_RUNS, 'filter', wire_filter.before)
        case wo.ListRunsReqFilterChildrenOf() | wo.ListRunsReqFilterStepsOf() | wo.ListRunsReqFilterRerunsOf():
            return None
        case _:
            assert_never(wire_filter)


def build_list_runs_call(
    run_filter: RunFilter, *, page_size: int, after: PageCursor | None
) -> tuple[bytes, bytes] | InvalidCall:
    refused = _refused_filter(run_filter._wire_filter)
    if refused is not None:
        return refused
    req = wo.ListRunsReq(
        filter=run_filter._wire_filter,
        page_size=page_size,
        after=None if after is None else after.to_text(),
    )
    return wo.encode_list_runs(req)


def decode_list_runs_reply(answered: bool, meta: bytes, values: bytes) -> ListRunsOutcome:
    if not answered:
        # SAFETY: the call's own decoder gives the narrow reason union of this call.
        return cast('ListRunsOutcome', not_read(decode_refusal(meta), CallName.LIST_RUNS, lambda r: r))
    ans = wo.decode_list_runs_answer(meta, values)
    items = tuple(_decode_run_summary(it) for it in ans.items)
    nxt = None if ans.next_page is None else PageCursor._from_raw(ans.next_page)
    return Found(RunPage(items, nxt, _parse_feed_pos_trusted(ans.position)))


def _parse_worker_id_trusted(text: str) -> WorkerId:
    parsed = WorkerId.parse(text)
    if isinstance(parsed, Ok):
        return parsed.value
    raise PerennialDefect('wire.worker_id', f'core returned unparseable worker id {text!r}')


def _drain_clock(drain: wo.ReadHealthAnsWorkersWorkersItemReportedWorkerSnapshotChildProcessesItemDrain) -> DrainClock:
    match drain:
        case wo.ReadHealthAnsWorkersWorkersItemReportedWorkerSnapshotChildProcessesItemDrainNoDrainClock():
            return NoDrainClock()
        case wo.ReadHealthAnsWorkersWorkersItemReportedWorkerSnapshotChildProcessesItemDrainRunning(
            started_at=started_at, deadline=deadline
        ):
            return DrainClockRunning(started_at=started_at, deadline=deadline)
        case _:
            assert_never(drain)


def _worker_state_code(state: wo.ReadHealthAnsWorkersWorkersItemReportedWorkerState | wo.ReadHealthAnsWorkersWorkersItemNotYetReportedWorkerState) -> WorkerStateCode:
    match state:
        case wo.ReadHealthAnsWorkersWorkersItemReportedWorkerStateLive():
            return WorkerStateCode.LIVE
        case wo.ReadHealthAnsWorkersWorkersItemReportedWorkerStateDrainRequested():
            return WorkerStateCode.DRAIN_REQUESTED
        case wo.ReadHealthAnsWorkersWorkersItemReportedWorkerStateStopped():
            return WorkerStateCode.STOPPED
        case wo.ReadHealthAnsWorkersWorkersItemReportedWorkerStateDeclaredDead():
            return WorkerStateCode.DECLARED_DEAD
        case _:
            assert_never(state)


def _worker_facts(w: wo.ReadHealthAnsWorkersWorkersItemReportedWorker) -> WorkerFacts:
    """The facts of a worker that wrote a snapshot of itself."""
    s = w.snapshot
    seats_total = s.seats.isolated + s.seats.shared_async + s.seats.shared_thread
    children = tuple(
        ChildProcessFacts(
            pid=cp.pid,
            execution=ExecutionKind(cp.mode),
            state=cp.state,
            occupants=cp.occupants,
            stuck=cp.stuck_occupants,
            drain=_drain_clock(cp.drain),
        )
        for cp in s.child_processes
    )
    return WorkerFacts(
        id=_parse_worker_id_trusted(w.id),
        profile=s.profile,
        state=_worker_state_code(w.state),
        hostname=s.hostname,
        pid=s.pid,
        started_at=w.started_at,
        snapshot_at=s.snapshot_at,
        last_beat_at=w.last_beat_at,
        memory_bytes=s.memory_bytes,
        children_memory_bytes=s.children_memory_bytes,
        cpu_millicores=s.cpu_millicores,
        children_cpu_millicores=s.children_cpu_millicores,
        attempts_running=s.attempts_running,
        attempts_claimed=s.attempts_claimed,
        wake_ups_running=s.wake_ups_running,
        seats_busy=s.seats_busy,
        seats_total=seats_total,
        seats_isolated=s.seats.isolated,
        seats_shared_async=s.seats.shared_async,
        seats_shared_thread=s.seats.shared_thread,
        seats_down=s.seats.down,
        telemetry_state=s.telemetry,
        queues=s.queues,
        tasks_without_body=s.tasks_without_body,
        tasks_without_body_count=s.tasks_without_body_count,
        child_processes=children,
        child_process_count=s.child_process_count,
        app_databases_without_listen=tuple(
            AppDatabaseWithoutListen(name=database.name, since=database.since) for database in s.app_databases_without_listen
        ),
    )


def _refusal_code(count: wo.ReadHealthAnsRefusedHeldCallsByCodeItem) -> HeldCallRefusalCode | DeployCode | InvalidCallCode:
    match count.kind:
        case 'REASON':
            # SAFETY: the core gives the kind `REASON` with a member of `HeldCallRefusalCode` only.
            return cast('HeldCallRefusalCode', count.code)
        case 'DEPLOY':
            return DeployCode(count.code)
        case 'INVALID_CALL':
            return InvalidCallCode(count.code)
        case _:
            assert_never(count.kind)


def decode_health_reply(answered: bool, meta: bytes, values: bytes) -> HealthOutcome:
    if not answered:
        # SAFETY: the call's own decoder gives the narrow reason union of this call.
        return cast('HealthOutcome', not_read(decode_refusal(meta), CallName.HEALTH, lambda r: r))
    ans = wo.decode_read_health_answer(meta, values)
    workers: list[WorkerFacts | WorkerWithoutSnapshot] = []
    for item in ans.workers.workers:
        match item:
            case wo.ReadHealthAnsWorkersWorkersItemReported(worker=w):
                workers.append(_worker_facts(w))
            case wo.ReadHealthAnsWorkersWorkersItemNotYetReported(worker=w):
                workers.append(
                    WorkerWithoutSnapshot(
                        id=_parse_worker_id_trusted(w.id),
                        state=_worker_state_code(w.state),
                        started_at=w.started_at,
                        last_beat_at=w.last_beat_at,
                    )
                )
            case _:
                assert_never(item)
    checks = tuple(
        HealthCheck(name=HealthCheckName(c.name), status=HealthCheckStatus(c.status), detail=c.detail)
        for c in ans.checks
    )
    refused = ans.refused_held_calls
    counts = tuple(RefusedHeldCallCount(code=_refusal_code(one), calls=one.calls) for one in refused.by_code)
    return Found(
        HealthReport(
            workers=tuple(workers),
            checks=checks,
            refused_held_calls=RefusedHeldCalls(window=refused.window, by_code=counts),
        )
    )


def decode_registered_workflow_reply(answered: bool, meta: bytes, values: bytes) -> RegisteredWorkflowOutcome:
    if not answered:
        # SAFETY: the call's own decoder gives the narrow reason union of this call.
        return cast('RegisteredWorkflowOutcome', not_read(decode_refusal(meta), CallName.REGISTERED_WORKFLOW, lambda r: r))
    ans = wo.decode_read_registered_workflow_answer(meta, values)
    versions = tuple(
        RegisteredVersion(
            version=v.version,
            queue=v.queue,
            execution=ExecutionKind(v.execution),
            registered_at=v.registered_at,
        )
        for v in ans.versions
    )
    return Found(RegisteredWorkflow(name=ans.name, versions=versions))


def decode_database_time_reply(answered: bool, meta: bytes, values: bytes) -> DatabaseTimeOutcome:
    if not answered:
        # SAFETY: the call's own decoder gives the narrow reason union of this call.
        return cast('DatabaseTimeOutcome', not_read(decode_refusal(meta), CallName.DATABASE_TIME, lambda r: r))
    return Found(wo.decode_read_database_time_answer(meta, values))


def decode_check_live_reply(answered: bool, meta: bytes, values: bytes) -> LiveCheckOutcome:
    from perennial._app import (
        CheckSubject,
        ConfigProblem,
        NoSourceCause,
        NoSourceLocation,
        ProblemLocation,
        ShortSample,
        SourceLocation,
    )

    if not answered:
        # SAFETY: the core refusal profile of `check_live` allows only the deploy and transient reasons of `OpsRead`.
        return cast('LiveCheckOutcome', NotChecked(reason_of(decode_refusal(meta), CallName.CHECK_LIVE)))
    ans = wo.decode_check_live_answer(meta, values)

    def location_of(item: wo.CheckLiveAnsProblemsProblemsItem) -> ProblemLocation:
        match item.location:
            case wo.CheckLiveAnsProblemsProblemsItemLocationAtSource(file=file, line=line, column=column):
                return SourceLocation(file=file, line=line, column=column)
            case wo.CheckLiveAnsProblemsProblemsItemLocationNoSource(cause=cause):
                return NoSourceLocation(cause=NoSourceCause(cause))
            case _:
                assert_never(item.location)

    def short_samples_of(
        listed: tuple[wo.CheckLiveAnsPassedShortSamplesItem, ...] | tuple[wo.CheckLiveAnsProblemsShortSamplesItem, ...],
    ) -> tuple[ShortSample, ...]:
        return tuple(
            ShortSample(values_of=s.values_of, judged=s.judged, wanted=s.wanted, rows_read=s.rows_read) for s in listed
        )

    match ans:
        case wo.CheckLiveAnsPassed(installation=installation, short_samples=short):
            return LiveCheckPassed(installation=installation, short_samples=short_samples_of(short))
        case wo.CheckLiveAnsProblems(problems=listed, installation=installation, short_samples=short):
            probs = tuple(
                ConfigProblem(
                    code=check_problem_code_of(p.code),
                    severity=p.severity,
                    subject=CheckSubject(text=p.subject),
                    detail=p.detail,
                    location=location_of(p),
                )
                for p in listed
            )
            if not probs:
                raise PerennialDefect('ops.check_live', 'the core answered problems and listed none')
            return LiveCheckReport(
                problems=tuple(p for p in probs if p.severity == 'PROBLEM'),
                findings=tuple(p for p in probs if p.severity == 'FINDING'),
                installation=installation, short_samples=short_samples_of(short)
            )
        case _:
            assert_never(ans)


def decode_install_outbox_reply(answered: bool, meta: bytes, values: bytes) -> OutboxInstallOutcome:
    if not answered:
        reason = reason_of(decode_refusal(meta), CallName.INSTALL_OUTBOX)
        outcome = OutboxNotInstalled(reason)
        if not isinstance(reason, (InvalidCall, DeployError, TransientError)):
            raise PerennialDefect(
                CallName.INSTALL_OUTBOX.value,
                f'install_outbox met an unexpected refusal reason: {reason!r}',
            )
        # SAFETY: the core refusal profile of `install_outbox` allows only the invalid, deploy and transient codes of its call.
        return cast('OutboxInstallOutcome', outcome)
    ans = wo.decode_install_outbox_answer(meta, values)
    match ans:
        case wo.InstallOutboxAnsInstalled():
            return OutboxInstalled()
        case wo.InstallOutboxAnsAlreadyCurrent():
            return OutboxAlreadyCurrent()
        case _:
            assert_never(ans)


def decode_replay_test_reply(answered: bool, meta: bytes, values: bytes) -> ReplayTestOutcome:
    from perennial._app import (
        NoStepReached,
        ReplayCouldNotTestGroup,
        ReplayCouldNotTestReason,
        ReplayQuarantineGroup,
        ReplayReport,
    )

    if not answered:
        # SAFETY: the core refusal profile of `replay_test` allows only the invalid, deploy and transient reasons of its call.
        return cast('ReplayTestOutcome', NotTested(reason_of(decode_refusal(meta), CallName.REPLAY_TEST)))
    ans = wo.decode_replay_test_answer(meta, values)

    def step_of(item: wo.ReplayTestAnsCouldNotTestItem) -> int | NoStepReached:
        match item.step:
            case wo.ReplayTestAnsCouldNotTestItemStepNoStepReached():
                return NoStepReached()
            case wo.ReplayTestAnsCouldNotTestItemStepStep(number=number):
                return number
            case _:
                assert_never(item.step)

    groups = tuple(
        ReplayQuarantineGroup(
            workflow_name=g.workflow_name,
            workflow_version=g.workflow_version,
            first_difference=g.first_difference,
            runs=tuple(WorkflowRunId._from_uuid(u) for u in g.runs),
            total=g.total,
        )
        for g in ans.groups
    )
    could_not = tuple(
        ReplayCouldNotTestGroup(
            workflow_name=c.workflow_name,
            workflow_version=c.workflow_version,
            step=step_of(c),
            reason=ReplayCouldNotTestReason(c.reason),
            runs=tuple(WorkflowRunId._from_uuid(u) for u in c.runs),
            total=c.total,
        )
        for c in ans.could_not_test
    )
    report = ReplayReport(tested=ans.tested, not_tested=ans.not_tested, could_not_test=could_not)
    if groups:
        return ReplayFoundProblems(groups=(groups[0], *groups[1:]), report=report)
    if could_not or ans.not_tested > 0:
        return ReplayIncomplete(report=report)
    return ReplayClean(report=report)


def build_workflow_run_of_id_call(run: WorkflowRunId) -> tuple[bytes, bytes]:
    """`app.workflow_run(id)`: reads the workflow, the version and the form of the run, and no value of it."""
    return wo.encode_read_workflow_definition(wo.ReadWorkflowDefinitionReq(run=run._uuid))


def decode_workflow_run_of_id_reply(answered: bool, meta: bytes, values: bytes, run: WorkflowRunId) -> WorkflowRunReadOutcome:
    """The ref of the form that the run has: a durable-function run or a graph run, with its values left encoded."""
    if not answered:
        # SAFETY: the call's own decoder gives the narrow reason union of this call.
        return cast('WorkflowRunReadOutcome', not_read(decode_refusal(meta), CallName.STATE, lambda r: r))
    found = wo.decode_read_workflow_definition_answer(meta, values)
    match found.form:
        case 'GRAPH':
            return Found(GraphRunRef[Any, Any](run, found.workflow_name, found.version, None))
        case 'DURABLE_FUNCTION':
            return Found(DurableRunRef[Any, Any, Any](run, found.workflow_name, found.version, None))
        case _:
            assert_never(found.form)
