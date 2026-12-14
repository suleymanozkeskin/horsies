"""Wire encoders and decoders for reads, waits, commands, schedules, queues, limits, feed, and ops."""
# pyright: reportPrivateUsage=false

from __future__ import annotations

import uuid
from collections.abc import Mapping
from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING, Any, Final, Literal, assert_never, cast
from zoneinfo import ZoneInfo

from horsies._catalog import wire_ops as wo
from horsies._catalog.catalog import (
    BuiltInCode,
    CancelCause,
    CheckProblemCode,
    ChildProcessExitKind,
    DeadlineCause,
    ExecutionKind,
    LimitPlace,
    QuarantineReason,
    RefusalCode,
    RunEndKind,
    TaskRunStateCode,
    WhenFull,
    WorkflowCommand,
    WorkflowFailureCause,
    WorkflowRunStateCode,
)
from horsies._results import (
    CallName,
    HorsiesDefect,
    InvalidCall,
    Ok,
    RefusalSubject,
    ValueErased,
)
from horsies._runs import (
    AttemptCancelled,
    AttemptCompleted,
    AttemptEndedByHorsies,
    AttemptFacts,
    AttemptFailed,
    Cancelled,
    ChangeToken,
    ChildProcessFacts,
    ChildStepReleased,
    CommandAlreadyInTargetState,
    CommandCommitted,
    CreatedByNoRun,
    DeadlinePassed,
    EncodedError,
    EncodedValue,
    EndedBy,
    EndHookOf,
    EndHooksStarted,
    EndJoinNotMet,
    EndRequestRecorded,
    EventAtPosition,
    FeedEmpty,
    FeedEvent,
    FeedPosition,
    FeedReaderRegistered,
    FeedReaderRemoved,
    FeedStart,
    FeedWindow,
    Fire,
    FiredRun,
    FireRefused,
    HealthCheck,
    HealthCheckName,
    HealthCheckStatus,
    HealthReport,
    MaxOpenChanged,
    NodeSkipped,
    NotPublishedYet,
    Origin,
    OutputChunk,
    OutputDone,
    OutputPosition,
    OutputRead,
    Page,
    PageCursor,
    Quarantine,
    QuarantineId,
    QueueState,
    QueueStateCode,
    RegisteredVersion,
    RegisteredWorkflow,
    ReplyNotComing,
    ReplyNotComingCause,
    RerunOf,
    RunLimitState,
    RunPage,
    RunSummary,
    ScheduledFire,
    ScheduleOwner,
    ScheduleState,
    ScheduleStateCode,
    Seen,
    SentByCaller,
    SentByRun,
    SignalAwaitingReply,
    StepFacts,
    StepKind,
    StepState,
    StepStateCode,
    SubjectNotEnded,
    SystemFailure,
    TaskRunId,
    TaskRunRef,
    TaskRunState,
    VersionMoveRecorded,
    WaitTimedOut,
    WorkerFacts,
    WorkerId,
    WorkerStateCode,
    WorkerWithoutSnapshot,
    WorkflowRunEvent,
    WorkflowRunId,
    WorkflowRunRef,
    WorkflowRunState,
)
from horsies.core.codec import (
    CodecError,
    decode_bytes,
    decode_error_outcome,
    encode_value,
    make_encoded_value,
)
from horsies.core.events_conv import decode_feed_event_raw, decode_workflow_run_event_raw
from horsies.core.refusals import decode_refusal
from horsies.core.wire_sends import (
    decode_repeat_command_applied,
    decode_repeat_fire_schedule,
    decode_repeat_request_end,
    decode_repeat_schedule_created,
    decode_repeat_set_max_open,
    decode_repeat_version_move,
)

if TYPE_CHECKING:
    from horsies._app import RunFilter
    from horsies._definitions import (
        DatabaseStepTask,
        PublishedValue,
        Retention,
        SchedulePattern,
        Task,
        Workflow,
    )

_EPOCH: Final[datetime] = datetime(1970, 1, 1, tzinfo=timezone.utc)


def _limit_place_from_wire(raw: str) -> LimitPlace:
    return LimitPlace(raw)


def _expected_name(name: str) -> str | None:
    return name if name else None


def _value_erased(call: CallName) -> ValueErased:
    return ValueErased(subject=RefusalSubject(call=call, target=None), detail='value erased by codec')


def _ref_types(
    ref: TaskRunRef[Any, Any, Any] | WorkflowRunRef[Any, Any, Any],
) -> tuple[object, object, Mapping[str, type], bool]:
    defn = ref._definition
    if defn is None:
        return EncodedValue, EncodedValue, {}, True
    return (
        getattr(defn, '_input_type', object),
        getattr(defn, '_ok_type', object),
        getattr(defn, '_error_map', {}),
        False,
    )


def _origin_from_task_state(run: wo.ReadTaskStateAnsRun) -> Origin:
    if run.origin == 'SCHEDULE_FIRE':
        return ScheduledFire(schedule=run.schedule_name or '', fire_time=run.fire_time or _EPOCH)
    if run.origin == 'RERUN':
        return RerunOf(source=TaskRunId._from_uuid(run.rerun_of_task_run_id or uuid.UUID(int=0)))
    if run.origin == 'WORKFLOW_STEP':
        return SentByRun(run=WorkflowRunId._from_uuid(run.workflow_run_id or uuid.UUID(int=0)), step=run.step_seq)
    if run.origin == 'SENT_BY_DURABLE_FUNCTION':
        return SentByRun(
            run=WorkflowRunId._from_uuid(run.sent_by_workflow_run_id or uuid.UUID(int=0)),
            step=run.sent_by_step_seq,
        )
    if run.origin in ('STEP_HOOK', 'RUN_HOOK'):
        return EndHookOf(run=WorkflowRunId._from_uuid(run.workflow_run_id or uuid.UUID(int=0)), step=run.step_seq)
    return SentByCaller()


def _origin_from_wf_state(run: Any) -> Origin:
    origin = run.origin
    if origin == 'SCHEDULE_FIRE':
        return ScheduledFire(schedule=run.schedule_name or '', fire_time=run.fire_time or _EPOCH)
    if origin == 'RERUN':
        return RerunOf(source=WorkflowRunId._from_uuid(run.rerun_of_workflow_run_id or uuid.UUID(int=0)))
    if origin == 'CHILD_START':
        return SentByRun(
            run=WorkflowRunId._from_uuid(run.parent_workflow_run_id or uuid.UUID(int=0)),
            step=run.parent_step_seq,
        )
    if origin == 'DURABLE_START':
        return SentByRun(
            run=WorkflowRunId._from_uuid(run.started_by_workflow_run_id or uuid.UUID(int=0)),
            step=run.started_by_step_seq,
        )
    if origin == 'END_HOOK':
        return EndHookOf(
            run=WorkflowRunId._from_uuid(run.hook_of_workflow_run_id or uuid.UUID(int=0)),
            step=run.hook_of_step_seq,
        )
    return SentByCaller()


def _decode_idempotency_key(raw: object, call: CallName) -> str | ValueErased | None:
    if raw is None:
        return None
    if hasattr(raw, 'text'):
        return str(getattr(raw, 'text'))
    return _value_erased(call)


def _decode_wf_state_record(detail: Any, call: CallName) -> WorkflowRunState:
    run = detail.run
    quar: Quarantine | None = None
    if run.quarantine is not None:
        q = run.quarantine
        quar = Quarantine(
            id=QuarantineId._from_parts(q.id, run.workflow_run_id),
            reason=QuarantineReason(q.reason),
            detail=q.detail,
            since=q.since,
        )
    return WorkflowRunState(
        state=WorkflowRunStateCode(run.state_code),
        allowed_commands=frozenset(WorkflowCommand(c) for c in run.allowed_commands),
        workflow_name=run.workflow_name,
        workflow_version=run.version,
        form=run.form,
        origin=_origin_from_wf_state(run),
        started_at=run.started_at,
        due_at=run.due_at,
        deadline=run.deadline,
        idempotency_key=_decode_idempotency_key(run.idempotency_key, call),
        limit_place=_limit_place_from_wire(run.limit_place),
        pause_reason=run.pause_reason,
        quarantine=quar,
        end_requested_at=run.end_requested_at,
        end_window_ends_at=run.end_window_ends_at,
        pending_version_move=run.pending_version,
        trace_id=run.trace_id,
        end=None if run.end_kind is None else RunEndKind(run.end_kind),
    )


def _decode_task_state_record(ans: wo.ReadTaskStateAns) -> TaskRunState:
    run = ans.run
    queue_name = run.queue.name if isinstance(run.queue, wo.ReadTaskStateAnsRunQueueNamed) else None
    if isinstance(ans.state, wo.ReadTaskStateAnsStateLive):
        state_code = TaskRunStateCode(ans.state.facts.state_code)
        end_kind: RunEndKind | None = None
    else:
        state_code = TaskRunStateCode.ENDED
        end_kind = RunEndKind(ans.state.end.outcome)
    return TaskRunState(
        state=state_code,
        task_name=run.task_name,
        queue=queue_name,
        origin=_origin_from_task_state(run),
        sent_at=run.sent_at,
        due_at=run.due_at,
        deadline=run.deadline,
        idempotency_key=_decode_idempotency_key(run.idempotency_key, CallName.STATE),
        operation_key=run.operation_key,
        priority=run.priority,
        limit_place=_limit_place_from_wire(ans.limit_place),
        trace_id=run.trace_id,
        end=end_kind,
    )


# --- Reads & Waits


def build_state_call(run: TaskRunRef[Any, Any, Any] | WorkflowRunRef[Any, Any, Any]) -> tuple[bytes, bytes]:
    if isinstance(run, TaskRunRef):
        return wo.encode_read_task_state(wo.ReadTaskStateReq(run=run.id._uuid, expected=_expected_name(run.task_name)))
    return wo.encode_read_workflow_state(
        wo.ReadWorkflowStateReq(run=run.id._uuid, expected=_expected_name(run.workflow_name))
    )


def decode_state_reply(
    answered: bool, meta: bytes, values: bytes, run: TaskRunRef[Any, Any, Any] | WorkflowRunRef[Any, Any, Any]
) -> Any:
    if not answered:
        return decode_refusal(meta)
    if isinstance(run, TaskRunRef):
        return Ok(_decode_task_state_record(wo.decode_read_task_state_answer(meta, values)))
    return Ok(_decode_wf_state_record(wo.decode_read_workflow_state_answer(meta, values), CallName.STATE))


def build_input_call(run: TaskRunRef[Any, Any, Any] | WorkflowRunRef[Any, Any, Any]) -> tuple[bytes, bytes]:
    if isinstance(run, TaskRunRef):
        return wo.encode_read_task_input(wo.ReadTaskInputReq(run=run.id._uuid, expected=_expected_name(run.task_name)))
    return wo.encode_read_workflow_input(
        wo.ReadWorkflowInputReq(run=run.id._uuid, expected=_expected_name(run.workflow_name))
    )


def decode_input_reply(
    answered: bool, meta: bytes, values: bytes, run: TaskRunRef[Any, Any, Any] | WorkflowRunRef[Any, Any, Any]
) -> Any:
    if not answered:
        return decode_refusal(meta)
    raw = (
        wo.decode_read_task_input_answer(meta, values)
        if isinstance(run, TaskRunRef)
        else wo.decode_read_workflow_input_answer(meta, values)
    )
    in_tp, _, _, return_encoded = _ref_types(run)
    if return_encoded:
        return Ok(make_encoded_value(raw))
    return Ok(decode_bytes(raw, in_tp))


def build_published_call(
    run: TaskRunRef[Any, Any, Any] | WorkflowRunRef[Any, Any, Any], published: PublishedValue[Any]
) -> tuple[bytes, bytes]:
    if isinstance(run, TaskRunRef):
        return wo.encode_read_task_published(
            wo.ReadTaskPublishedReq(run=run.id._uuid, expected=_expected_name(run.task_name), value=published.name)
        )
    return wo.encode_read_workflow_published(
        wo.ReadWorkflowPublishedReq(run=run.id._uuid, expected=_expected_name(run.workflow_name), value=published.name)
    )


def decode_published_reply(
    answered: bool,
    meta: bytes,
    values: bytes,
    run: TaskRunRef[Any, Any, Any] | WorkflowRunRef[Any, Any, Any],
    published: PublishedValue[Any],
) -> Any:
    if not answered:
        return decode_refusal(meta)
    ans: wo.ReadTaskPublishedAns | wo.ReadWorkflowPublishedAns = (
        wo.decode_read_task_published_answer(meta, values)
        if isinstance(run, TaskRunRef)
        else wo.decode_read_workflow_published_answer(meta, values)
    )
    if isinstance(ans, (wo.ReadTaskPublishedAnsNotPublishedYet, wo.ReadWorkflowPublishedAnsNotPublishedYet)):
        return NotPublishedYet()
    return Ok(decode_bytes(ans.value, published._value_type))


def decode_attempts_reply(answered: bool, meta: bytes, values: bytes) -> Any:
    if not answered:
        return decode_refusal(meta)
    ans = wo.decode_read_attempts_answer(meta, values)
    out: list[AttemptFacts] = []
    for item in ans.attempts:
        end_obj: AttemptCompleted | AttemptFailed | AttemptEndedByHorsies | AttemptCancelled | None = None
        if item.ended_at is not None and not isinstance(item.status, wo.ReadAttemptsAnsAttemptsItemStatusLive):
            end_obj = _decode_attempt_end(item)
        out.append(
            AttemptFacts(
                number=item.attempt,
                worker=WorkerId._from_int(item.worker_id if item.worker_id is not None else 0),
                claimed_at=item.claimed_at if item.claimed_at is not None else _EPOCH,
                began_at=item.began_at,
                claims=item.claims,
                end=end_obj,
                ended_how=None if item.ended_how is None else BuiltInCode(item.ended_how),
                exit_kind=None if item.exit_kind is None else ChildProcessExitKind(item.exit_kind),
                exit_value=item.exit_value,
            )
        )
    return Ok(tuple(out))


def _decode_attempt_end(item: wo.ReadAttemptsAnsAttemptsItem) -> AttemptCompleted | AttemptFailed | AttemptEndedByHorsies | AttemptCancelled:
    ended_at = item.ended_at if item.ended_at is not None else _EPOCH
    cause = item.cause
    if isinstance(cause, wo.ReadAttemptsAnsAttemptsItemCauseNoCause):
        return AttemptCompleted(ended_at=ended_at)
    if isinstance(cause, wo.ReadAttemptsAnsAttemptsItemCauseDeclaredError):
        raw_data = item.error_data.value if isinstance(item.error_data, wo.ReadAttemptsAnsAttemptsItemErrorDataDecoded) else b'null'
        return AttemptFailed(error=EncodedError(code=cause.error.code, data=make_encoded_value(raw_data)), ended_at=ended_at)
    if isinstance(cause, wo.ReadAttemptsAnsAttemptsItemCauseCancel):
        return AttemptCancelled(cause=CancelCause(cause.cause), ended_at=ended_at)
    if isinstance(cause, wo.ReadAttemptsAnsAttemptsItemCauseStoppedAtStopRequest):
        return AttemptCancelled(cause=CancelCause.CANCELLED_BY_OPERATOR, ended_at=ended_at)
    code = (
        BuiltInCode(cause.code)
        if isinstance(cause, wo.ReadAttemptsAnsAttemptsItemCauseBuiltIn)
        else BuiltInCode.UNHANDLED_EXCEPTION
    )
    ended_by = EndedBy.RECOVERY if item.ended_by == 'RECOVERY' else EndedBy.WORKER
    return AttemptEndedByHorsies(code=code, ended_by=ended_by, ended_at=ended_at)


def _step_facts_from_wire(item: wo.ReadStepsAnsItemsItem | wo.ReadStepAns) -> StepFacts:
    run_id: TaskRunId | WorkflowRunId | None = None
    if item.task_run_id is not None:
        run_id = TaskRunId._from_uuid(item.task_run_id)
    elif item.child_workflow_run_id is not None:
        run_id = WorkflowRunId._from_uuid(item.child_workflow_run_id)
    elif item.target_workflow_run_id is not None:
        run_id = WorkflowRunId._from_uuid(item.target_workflow_run_id)
    return StepFacts(
        number=item.step_seq,
        node=item.node_id,
        kind=StepKind(item.kind),
        state=StepStateCode(item.state),
        run=run_id,
        recorded_at=item.recorded_at,
        end=None if item.end is None else RunEndKind(item.end),
    )


def decode_steps_reply(answered: bool, meta: bytes, values: bytes) -> Any:
    if not answered:
        return decode_refusal(meta)
    ans = wo.decode_read_steps_answer(meta, values)
    items = tuple(_step_facts_from_wire(it) for it in ans.items)
    nxt = None if ans.next is None else PageCursor._from_raw(ans.next)
    return Ok(Page(items, nxt))


def build_step_call(
    run: WorkflowRunRef[Any, Any, Any],
    step: str | int,
    definition: Task[Any, Any, Any] | DatabaseStepTask[Any, Any, Any] | Workflow[Any, Any, Any],
) -> tuple[bytes, bytes]:
    from horsies._definitions import AnyWorkflow

    step_arg: wo.ReadStepReqStep = (
        wo.ReadStepReqStepNode(node=step) if isinstance(step, str) else wo.ReadStepReqStepNumber(number=step)
    )
    kind: Literal['task', 'workflow'] = 'workflow' if isinstance(definition, AnyWorkflow) else 'task'
    req = wo.ReadStepReq(
        run=run.id._uuid,
        expected=_expected_name(run.workflow_name),
        step=step_arg,
        definition=wo.ReadStepReqDefinition(kind=kind, name=definition.name),
    )
    return wo.encode_read_step(req)


def decode_step_reply(
    answered: bool,
    meta: bytes,
    values: bytes,
    definition: Task[Any, Any, Any] | DatabaseStepTask[Any, Any, Any] | Workflow[Any, Any, Any],
) -> Any:
    if not answered:
        return decode_refusal(meta)
    ans = wo.decode_read_step_answer(meta, values)
    facts = _step_facts_from_wire(ans)
    outcome = _decode_step_outcome_wire(ans.outcome, ans.ended_at or _EPOCH, definition._ok_type, definition._error_map)
    if isinstance(outcome, ValueErased):
        return outcome
    return Ok(StepState(facts, outcome))


def _decode_step_outcome_wire(
    out: wo.ReadStepAnsOutcome | None,
    ended_at: datetime,
    ok_tp: object,
    error_map: Mapping[str, type],
) -> Any:
    if out is None:
        return None
    match out:
        case wo.ReadStepAnsOutcomeSucceeded(value=v):
            if isinstance(v, wo.ReadStepAnsOutcomeSucceededValueErased):
                return _value_erased(CallName.STEP)
            return Ok(decode_bytes(v.value, ok_tp, error_map=error_map))
        case wo.ReadStepAnsOutcomeFailed(code=code, message=msg, data=data):
            if isinstance(data, wo.ReadStepAnsOutcomeFailedDataErased):
                return _value_erased(CallName.STEP)
            data_bytes = data.value if isinstance(data, wo.ReadStepAnsOutcomeFailedDataDecoded) else None
            return decode_error_outcome(code, msg, data_bytes, error_map, ended_at=ended_at)
        case wo.ReadStepAnsOutcomeSignalConsumed(payload=p):
            if isinstance(p, wo.ReadStepAnsOutcomeSignalConsumedPayloadErased):
                return _value_erased(CallName.STEP)
            if isinstance(p, wo.ReadStepAnsOutcomeSignalConsumedPayloadDecoded):
                return Ok(decode_bytes(p.value, ok_tp))
            return Ok(None)
        case wo.ReadStepAnsOutcomeSystemFailure(code=c, message=msg):
            if isinstance(c, wo.ReadStepAnsOutcomeSystemFailureCodeBuiltIn):
                sf_code: BuiltInCode | WorkflowFailureCause = BuiltInCode(c.code)
            else:
                sf_code = WorkflowFailureCause(c.cause)
            return SystemFailure(code=sf_code, detail=msg or '', ended_at=ended_at)
        case wo.ReadStepAnsOutcomeCancelled(cause=c):
            return Cancelled(cause=CancelCause(c), ended_at=ended_at)
        case wo.ReadStepAnsOutcomeDeadlinePassed(cause=c):
            return DeadlinePassed(cause=DeadlineCause(c), ended_at=ended_at)
        case wo.ReadStepAnsOutcomeEndJoinNotMet(not_completed=nc, total=tot):
            return EndJoinNotMet(not_completed=nc, total=tot, ended_at=ended_at)
        case wo.ReadStepAnsOutcomeNodeSkipped(node=n):
            return NodeSkipped(node=n)
        case wo.ReadStepAnsOutcomeChildStepReleased(child=cid, released_at=at):
            return ChildStepReleased(child=WorkflowRunId._from_uuid(cid), released_at=at)
        case _:
            assert_never(out)


def build_end_hooks_call(run: WorkflowRunRef[Any, Any, Any], step: str | int | None) -> tuple[bytes, bytes]:
    if step is None:
        return wo.encode_read_run_end_hooks(
            wo.ReadRunEndHooksReq(run=run.id._uuid, expected=_expected_name(run.workflow_name))
        )
    step_arg: wo.ReadStepEndHooksReqStep = (
        wo.ReadStepEndHooksReqStepNode(node=step) if isinstance(step, str) else wo.ReadStepEndHooksReqStepNumber(number=step)
    )
    return wo.encode_read_step_end_hooks(
        wo.ReadStepEndHooksReq(run=run.id._uuid, expected=_expected_name(run.workflow_name), step=step_arg)
    )


def decode_end_hooks_reply(answered: bool, meta: bytes, values: bytes, has_step: bool) -> Any:
    if not answered:
        return decode_refusal(meta)
    ans: wo.ReadRunEndHooksAns | wo.ReadStepEndHooksAns = (
        wo.decode_read_step_end_hooks_answer(meta, values)
        if has_step
        else wo.decode_read_run_end_hooks_answer(meta, values)
    )
    if isinstance(ans, (wo.ReadRunEndHooksAnsSubjectNotEnded, wo.ReadStepEndHooksAnsSubjectNotEnded)):
        return SubjectNotEnded()
    runs = tuple(
        TaskRunId._from_uuid(r.id) if r.kind == 'task' else WorkflowRunId._from_uuid(r.id)
        for r in ans.runs
    )
    return Ok(EndHooksStarted(runs=runs))


def decode_history_reply(answered: bool, meta: bytes, values: bytes) -> Any:
    if not answered:
        return decode_refusal(meta)
    ans = wo.decode_read_history_answer(meta, values)
    items: tuple[tuple[datetime, WorkflowRunEvent], ...] = tuple(
        (it.at, decode_workflow_run_event_raw(it.notice)) for it in ans.items
    )
    nxt = None if ans.next is None else PageCursor._from_raw(ans.next)
    return Ok(Page(items, nxt))


def build_wait_call(run: TaskRunRef[Any, Any, Any] | WorkflowRunRef[Any, Any, Any], max_wait: timedelta) -> tuple[bytes, bytes]:
    if isinstance(run, TaskRunRef):
        return wo.encode_wait_task_run(
            wo.WaitTaskRunReq(run=run.id._uuid, expected=_expected_name(run.task_name), max_wait=max_wait)
        )
    return wo.encode_wait_workflow_run(
        wo.WaitWorkflowRunReq(run=run.id._uuid, expected=_expected_name(run.workflow_name), max_wait=max_wait)
    )


def decode_wait_reply_run(
    answered: bool, meta: bytes, values: bytes, run: TaskRunRef[Any, Any, Any] | WorkflowRunRef[Any, Any, Any]
) -> Any:
    if not answered:
        return decode_refusal(meta)
    _, ok_tp, error_map, return_encoded = _ref_types(run)
    if isinstance(run, TaskRunRef):
        ans = wo.decode_wait_task_run_answer(meta, values)
        if isinstance(ans, wo.WaitTaskRunAnsTimedOut):
            return WaitTimedOut(state=TaskRunStateCode(ans.last_state))
        return _decode_task_wait_end(ans.end, ok_tp, error_map, return_encoded)
    wf_ans = wo.decode_wait_workflow_run_answer(meta, values)
    if isinstance(wf_ans, wo.WaitWorkflowRunAnsTimedOut):
        return WaitTimedOut(state=WorkflowRunStateCode(wf_ans.state))
    return _decode_workflow_wait_end(wf_ans.detail, ok_tp, error_map, return_encoded)


def _decode_task_wait_end(
    end: wo.WaitTaskRunAnsEndedEnd,
    ok_tp: object,
    error_map: Mapping[str, type],
    return_encoded: bool,
) -> Any:
    if end.outcome == 'COMPLETED':
        if isinstance(end.result, wo.WaitTaskRunAnsEndedEndResultErased):
            return _value_erased(CallName.WAIT)
        raw = end.result.value if isinstance(end.result, wo.WaitTaskRunAnsEndedEndResultDecoded) else b'null'
        return Ok(make_encoded_value(raw) if return_encoded else decode_bytes(raw, ok_tp, error_map=error_map))
    if end.outcome == 'CANCELLED':
        cause = (
            CancelCause(end.cause.cause)
            if isinstance(end.cause, wo.WaitTaskRunAnsEndedEndCauseCancel)
            else CancelCause.TASK_RUN_CANCELLED_BY_OPERATOR
        )
        return Cancelled(cause=cause, ended_at=end.ended_at)
    if end.outcome == 'DEADLINE_PASSED':
        dl_cause = (
            DeadlineCause(end.cause.cause)
            if isinstance(end.cause, wo.WaitTaskRunAnsEndedEndCauseDeadline)
            else DeadlineCause.DEADLINE_PASSED_BEFORE_ATTEMPT
        )
        return DeadlinePassed(cause=dl_cause, ended_at=end.ended_at)
    if isinstance(end.error_data, wo.WaitTaskRunAnsEndedEndErrorDataErased):
        return _value_erased(CallName.WAIT)
    data_bytes = end.error_data.value if isinstance(end.error_data, wo.WaitTaskRunAnsEndedEndErrorDataDecoded) else None
    if isinstance(end.cause, wo.WaitTaskRunAnsEndedEndCauseDeclaredError):
        return decode_error_outcome(
            end.cause.error.code,
            end.error_message,
            data_bytes,
            error_map,
            ended_at=end.ended_at,
            return_encoded=return_encoded,
        )
    if isinstance(end.cause, wo.WaitTaskRunAnsEndedEndCauseBuiltIn):
        return SystemFailure(code=BuiltInCode(end.cause.code), detail=end.error_message or '', ended_at=end.ended_at)
    code_str = end.error_code or BuiltInCode.UNHANDLED_EXCEPTION.value
    return decode_error_outcome(
        code_str, end.error_message, data_bytes, error_map, ended_at=end.ended_at, return_encoded=return_encoded
    )


def _decode_workflow_wait_end(
    detail: wo.WaitWorkflowRunAnsEndedDetail,
    ok_tp: object,
    error_map: Mapping[str, type],
    return_encoded: bool,
) -> Any:
    run = detail.run
    ended_at = run.ended_at if run.ended_at is not None else _EPOCH
    if run.end_kind == 'COMPLETED':
        if isinstance(detail.result_or_error, wo.WaitWorkflowRunAnsEndedDetailResultOrErrorErased):
            return _value_erased(CallName.WAIT)
        raw = (
            detail.result_or_error.value
            if isinstance(detail.result_or_error, wo.WaitWorkflowRunAnsEndedDetailResultOrErrorDecoded)
            else b'null'
        )
        return Ok(make_encoded_value(raw) if return_encoded else decode_bytes(raw, ok_tp, error_map=error_map))
    if run.end_kind == 'CANCELLED':
        cause = (
            CancelCause(detail.end_cause.cause)
            if isinstance(detail.end_cause, wo.WaitWorkflowRunAnsEndedDetailEndCauseCancel)
            else CancelCause.CANCELLED_BY_OPERATOR
        )
        return Cancelled(cause=cause, ended_at=ended_at)
    if run.end_kind == 'DEADLINE_PASSED':
        dl_cause = (
            DeadlineCause(detail.end_cause.cause)
            if isinstance(detail.end_cause, wo.WaitWorkflowRunAnsEndedDetailEndCauseDeadline)
            else DeadlineCause.WORKFLOW_RUN_DEADLINE_PASSED
        )
        return DeadlinePassed(cause=dl_cause, ended_at=ended_at)
    if detail.failure is not None:
        f = detail.failure
        fc = f.cause
        if isinstance(fc, wo.WaitWorkflowRunAnsEndedDetailFailureCauseEndJoinNotMet):
            return EndJoinNotMet(not_completed=fc.not_completed, total=fc.total, ended_at=ended_at)
        if isinstance(fc, wo.WaitWorkflowRunAnsEndedDetailFailureCauseFailedByOperator):
            return SystemFailure(code=WorkflowFailureCause.FAILED_BY_OPERATOR, detail=f.message or '', ended_at=ended_at)
        if isinstance(fc, wo.WaitWorkflowRunAnsEndedDetailFailureCauseFailedByRun):
            return SystemFailure(code=WorkflowFailureCause.FAILED_BY_RUN, detail=f.message or '', ended_at=ended_at)
        if isinstance(fc, wo.WaitWorkflowRunAnsEndedDetailFailureCauseBuiltIn):
            return SystemFailure(code=BuiltInCode(fc.code), detail=f.message or '', ended_at=ended_at)
        if isinstance(f.data, wo.WaitWorkflowRunAnsEndedDetailFailureDataErased):
            return _value_erased(CallName.WAIT)
        data_bytes = f.data.value if isinstance(f.data, wo.WaitWorkflowRunAnsEndedDetailFailureDataDecoded) else None
        return decode_error_outcome(
            fc.error.code, f.message, data_bytes, error_map, ended_at=ended_at, return_encoded=return_encoded
        )
    if isinstance(detail.end_cause, wo.WaitWorkflowRunAnsEndedDetailEndCauseFailedByCommand):
        wf_code = (
            WorkflowFailureCause.FAILED_BY_OPERATOR
            if detail.end_cause.issuer == 'OPERATOR'
            else WorkflowFailureCause.FAILED_BY_RUN
        )
        return SystemFailure(code=wf_code, detail=detail.end_cause.reason, ended_at=ended_at)
    return SystemFailure(code=BuiltInCode.UNHANDLED_EXCEPTION, detail='workflow failed', ended_at=ended_at)


def build_wait_change_call(
    run: WorkflowRunRef[Any, Any, Any], *, after: ChangeToken | None, max_wait: timedelta
) -> tuple[bytes, bytes]:
    if after is None:
        return wo.encode_wait_change(
            wo.WaitChangeReq(run=run.id._uuid, expected=_expected_name(run.workflow_name), max_wait=max_wait)
        )
    return wo.encode_wait_change_after(
        wo.WaitChangeAfterReq(
            run=run.id._uuid,
            expected=_expected_name(run.workflow_name),
            after=after.to_text(),
            max_wait=max_wait,
        )
    )


def decode_wait_change_reply(answered: bool, meta: bytes, values: bytes, has_after: bool) -> Any:
    if not answered:
        return decode_refusal(meta)
    ans: wo.WaitChangeAns | wo.WaitChangeAfterAns = (
        wo.decode_wait_change_after_answer(meta, values)
        if has_after
        else wo.decode_wait_change_answer(meta, values)
    )
    if isinstance(ans, (wo.WaitChangeAnsTimedOut, wo.WaitChangeAfterAnsTimedOut)):
        return WaitTimedOut(state=WorkflowRunStateCode(ans.state))
    wf_state = _decode_wf_state_record(ans.value, CallName.WAIT_CHANGE)
    return Ok(Seen(wf_state, ChangeToken._from_raw(ans.token), ans.skipped))


def build_wait_published_call(
    run: TaskRunRef[Any, Any, Any] | WorkflowRunRef[Any, Any, Any],
    published: PublishedValue[Any],
    *,
    after: ChangeToken | None,
    max_wait: timedelta,
) -> tuple[bytes, bytes]:
    if isinstance(run, TaskRunRef):
        if after is None:
            return wo.encode_wait_task_published(
                wo.WaitTaskPublishedReq(
                    run=run.id._uuid, expected=_expected_name(run.task_name), value=published.name, max_wait=max_wait
                )
            )
        return wo.encode_wait_task_published_after(
            wo.WaitTaskPublishedAfterReq(
                run=run.id._uuid,
                expected=_expected_name(run.task_name),
                value=published.name,
                after=after.to_text(),
                max_wait=max_wait,
            )
        )
    if after is None:
        return wo.encode_wait_workflow_published(
            wo.WaitWorkflowPublishedReq(
                run=run.id._uuid, expected=_expected_name(run.workflow_name), value=published.name, max_wait=max_wait
            )
        )
    return wo.encode_wait_workflow_published_after(
        wo.WaitWorkflowPublishedAfterReq(
            run=run.id._uuid,
            expected=_expected_name(run.workflow_name),
            value=published.name,
            after=after.to_text(),
            max_wait=max_wait,
        )
    )


def decode_wait_published_reply(
    answered: bool,
    meta: bytes,
    values: bytes,
    run: TaskRunRef[Any, Any, Any] | WorkflowRunRef[Any, Any, Any],
    published: PublishedValue[Any],
    has_after: bool,
) -> Any:
    if not answered:
        return decode_refusal(meta)
    if isinstance(run, TaskRunRef):
        t_ans: wo.WaitTaskPublishedAns | wo.WaitTaskPublishedAfterAns = (
            wo.decode_wait_task_published_after_answer(meta, values)
            if has_after
            else wo.decode_wait_task_published_answer(meta, values)
        )
        if isinstance(t_ans, (wo.WaitTaskPublishedAnsTimedOut, wo.WaitTaskPublishedAfterAnsTimedOut)):
            return WaitTimedOut(state=TaskRunStateCode(t_ans.last_state))
        return Ok(Seen(decode_bytes(t_ans.value, published._value_type), ChangeToken._from_raw(t_ans.token), t_ans.skipped))
    w_ans: wo.WaitWorkflowPublishedAns | wo.WaitWorkflowPublishedAfterAns = (
        wo.decode_wait_workflow_published_after_answer(meta, values)
        if has_after
        else wo.decode_wait_workflow_published_answer(meta, values)
    )
    if isinstance(w_ans, (wo.WaitWorkflowPublishedAnsTimedOut, wo.WaitWorkflowPublishedAfterAnsTimedOut)):
        return WaitTimedOut(state=WorkflowRunStateCode(w_ans.state))
    return Ok(Seen(decode_bytes(w_ans.value, published._value_type), ChangeToken._from_raw(w_ans.token), w_ans.skipped))


def build_wait_signal_reply_call(sent: SignalAwaitingReply[Any], max_wait: timedelta) -> tuple[bytes, bytes]:
    req = wo.WaitReplyReq(
        sent=wo.WaitReplyReqSent(
            receiver=wo.WaitReplyReqSentReceiver(
                workflow_run_id=sent.run._uuid,
                retention_class_id=sent._retention_class_id,
            ),
            dedup_digest=sent._dedup_digest if sent._dedup_digest is not None else uuid.UUID(int=sent._signal_seq or 0),
        ),
        max_wait=max_wait,
    )
    return wo.encode_wait_reply(req)


def decode_wait_signal_reply(answered: bool, meta: bytes, values: bytes, sent: SignalAwaitingReply[Any]) -> Any:
    if not answered:
        return decode_refusal(meta)
    ans = wo.decode_wait_reply_answer(meta, values)
    if isinstance(ans, wo.WaitReplyAnsReplied):
        return Ok(decode_bytes(ans.value, sent._reply_type_hint))
    if isinstance(ans, wo.WaitReplyAnsNotComing):
        return ReplyNotComing(cause=ReplyNotComingCause(ans.cause), receiver_end=RunEndKind(ans.receiver_end))
    return WaitTimedOut(state=WorkflowRunStateCode(ans.receiver_state))


def build_wait_output_call(
    run: TaskRunRef[Any, Any, Any], *, after: OutputPosition | None, max_wait: timedelta
) -> tuple[bytes, bytes]:
    after_wire = None if after is None else wo.WaitOutputReqAfter(attempt=after.attempt, number=after.number)
    return wo.encode_wait_output(
        wo.WaitOutputReq(run=run.id._uuid, expected=_expected_name(run.task_name), after=after_wire, max_wait=max_wait)
    )


def decode_wait_output_reply(answered: bool, meta: bytes, values: bytes) -> Any:
    if not answered:
        return decode_refusal(meta)
    ans = wo.decode_wait_output_answer(meta, values)
    if isinstance(ans, wo.WaitOutputAnsTimedOut):
        return WaitTimedOut(state=TaskRunStateCode(ans.last_state))
    if isinstance(ans, wo.WaitOutputAnsDone):
        return OutputDone(end=RunEndKind(ans.end.outcome))
    chunks: list[OutputChunk] = []
    for item in ans.chunks:
        if isinstance(item.data, wo.WaitOutputAnsChunksChunksItemDataErased):
            return _value_erased(CallName.WAIT_OUTPUT)
        if isinstance(item.data, wo.WaitOutputAnsChunksChunksItemDataDecoded):
            chunks.append(OutputChunk(number=item.seq, data=item.data.bytes))
    return Ok(OutputRead(attempt=ans.attempt, chunks=tuple(chunks), end_marker=ans.end_marker))


# --- Commands


def decode_command_applied_reply(answered: bool, meta: bytes, values: bytes, decode_fn: Any) -> Any:
    if not answered:
        return decode_refusal(meta, lost_decoder=decode_repeat_command_applied)
    ans = decode_fn(meta, values)
    if hasattr(ans, 'applied_at'):
        return Ok(CommandCommitted(applied_at=ans.applied_at))
    return Ok(CommandAlreadyInTargetState())


def decode_request_end_reply(answered: bool, meta: bytes, values: bytes) -> Any:
    if not answered:
        return decode_refusal(meta, lost_decoder=decode_repeat_request_end)
    ans = wo.decode_request_workflow_end_answer(meta, values)
    return Ok(EndRequestRecorded(window_ends_at=ans.window_ends_at, earlier_request_kept=ans.earlier_request_kept))


def decode_move_to_version_reply(answered: bool, meta: bytes, values: bytes) -> Any:
    if not answered:
        return decode_refusal(meta, lost_decoder=decode_repeat_version_move)
    ans = wo.decode_move_workflow_to_version_answer(meta, values)
    return Ok(VersionMoveRecorded(version=ans.version))


# --- Schedules / Queues / Limits / Feed / Ops


def build_schedule_create_or_change_call(
    *,
    is_change: bool,
    name: str,
    target: Task[Any, Any, Any] | Workflow[Any, Any, Any],
    input_val: object,
    pattern: SchedulePattern,
    timezone_val: ZoneInfo,
    catch_up: int,
    reason: str,
    retention: Retention | None,
    priority: int | None,
    deadline_after: timedelta | None,
) -> tuple[bytes, bytes] | InvalidCall:
    from horsies._definitions import Task

    call = CallName.CHANGE_SCHEDULE if is_change else CallName.CREATE_SCHEDULE
    try:
        plain_input = encode_value(input_val)
    except (CodecError, ValueError, TypeError) as err:
        return InvalidCall(
            code=cast('Any', RefusalCode.INPUT_REFUSED),
            field='input',
            subject=RefusalSubject(call=call, target=None),
            detail=str(err),
        )
    ret = retention if retention is not None else target._retention
    if not is_change:
        t_wire: wo.CreateScheduleReqTarget = (
            wo.CreateScheduleReqTargetTask(name=target.name, priority=priority, deadline_after=deadline_after)
            if isinstance(target, Task)
            else wo.CreateScheduleReqTargetWorkflow(name=target.name, version=target.version)
        )
        r_wire: wo.CreateScheduleReqRetention = (
            wo.CreateScheduleReqRetentionForever()
            if ret._days is None
            else wo.CreateScheduleReqRetentionDays(count=ret._days)
        )
        return wo.encode_create_schedule(
            wo.CreateScheduleReq(
                name=name,
                target=t_wire,
                input=plain_input,
                pattern=pattern._document,
                timezone=timezone_val.key,
                catch_up=catch_up,
                retention=r_wire,
                reason=reason,
            )
        )
    ct_wire: wo.ChangeScheduleReqTarget = (
        wo.ChangeScheduleReqTargetTask(name=target.name, priority=priority, deadline_after=deadline_after)
        if isinstance(target, Task)
        else wo.ChangeScheduleReqTargetWorkflow(name=target.name, version=target.version)
    )
    cr_wire: wo.ChangeScheduleReqRetention = (
        wo.ChangeScheduleReqRetentionForever()
        if ret._days is None
        else wo.ChangeScheduleReqRetentionDays(count=ret._days)
    )
    return wo.encode_change_schedule(
        wo.ChangeScheduleReq(
            name=name,
            target=ct_wire,
            input=plain_input,
            pattern=pattern._document,
            timezone=timezone_val.key,
            catch_up=catch_up,
            retention=cr_wire,
            reason=reason,
        )
    )


def decode_create_schedule_reply(answered: bool, meta: bytes, values: bytes) -> Any:
    from horsies._app import ScheduleCreated

    if not answered:
        return decode_refusal(meta, lost_decoder=decode_repeat_schedule_created)
    ans = wo.decode_create_schedule_answer(meta, values)
    return Ok(ScheduleCreated(first_fire_at=ans.first_fire_at))


def decode_fire_schedule_reply(answered: bool, meta: bytes, values: bytes) -> Any:
    if not answered:
        return decode_refusal(meta, lost_decoder=decode_repeat_fire_schedule)
    ans = wo.decode_fire_schedule_answer(meta, values)
    run_id: TaskRunId | WorkflowRunId = (
        TaskRunId._from_uuid(ans.run.id) if ans.run.kind == 'task' else WorkflowRunId._from_uuid(ans.run.id)
    )
    return Ok(FiredRun(fire_time=ans.fire_time, run=run_id, skipped_before=ans.skipped_before, already_fired=ans.already_fired))


def decode_schedule_state_reply(answered: bool, meta: bytes, values: bytes) -> Any:
    if not answered:
        return decode_refusal(meta)
    ans = wo.decode_read_schedule_state_answer(meta, values)
    return Ok(
        ScheduleState(
            state=ScheduleStateCode(ans.state),
            owner=ScheduleOwner(ans.owner),
            target=ans.target,
            next_fire_at=ans.next_fire_at,
        )
    )


def decode_schedule_fires_reply(answered: bool, meta: bytes, values: bytes) -> Any:
    if not answered:
        return decode_refusal(meta)
    ans = wo.decode_list_schedule_fires_answer(meta, values)
    out: list[Fire] = []
    for entry in ans.entries:
        k = entry.kind
        if isinstance(k, wo.ListScheduleFiresAnsEntriesItemKindFiredTaskRun):
            out.append(
                FiredRun(
                    fire_time=entry.fire_time,
                    run=TaskRunId._from_uuid(k.task_run_id),
                    skipped_before=k.skipped_before,
                    already_fired=False,
                )
            )
        elif isinstance(k, wo.ListScheduleFiresAnsEntriesItemKindFiredWorkflowRun):
            out.append(
                FiredRun(
                    fire_time=entry.fire_time,
                    run=WorkflowRunId._from_uuid(k.workflow_run_id),
                    skipped_before=k.skipped_before,
                    already_fired=False,
                )
            )
        else:
            code = cast(
                'Literal[RefusalCode.ID_RANGE_CLOSED, RefusalCode.RUN_LIMIT_FULL, RefusalCode.QUEUE_NOT_SERVED_FOR_TASK_MODE, RefusalCode.VALUE_OVER_REGISTERED_LIMIT, RefusalCode.FIRE_TIME_TAKEN_BY_ANOTHER_RUN]',
                RefusalCode(k.cause),
            )
            out.append(FireRefused(fire_time=entry.fire_time, code=code, skipped_before=k.skipped_before))
    nxt = None if ans.next_cursor is None else PageCursor._from_raw(ans.next_cursor)
    return Ok(Page(tuple(out), nxt))


def decode_queue_state_reply(answered: bool, meta: bytes, values: bytes) -> Any:
    if not answered:
        return decode_refusal(meta)
    ans = wo.decode_read_queue_state_answer(meta, values)
    st = QueueStateCode.CLAIMING if isinstance(ans.state, wo.ReadQueueStateAnsStateClaiming) else QueueStateCode.PAUSED
    return Ok(QueueState(state=st, waiting=ans.waiting, claimed=ans.claimed))


def decode_set_max_open_reply(answered: bool, meta: bytes, values: bytes) -> Any:
    if not answered:
        return decode_refusal(meta, lost_decoder=decode_repeat_set_max_open)
    ans = wo.decode_set_max_open_answer(meta, values)
    return Ok(MaxOpenChanged(max_open=ans.max_open, holders_above=ans.holders_above))


def decode_limit_state_reply(answered: bool, meta: bytes, values: bytes) -> Any:
    if not answered:
        return decode_refusal(meta)
    ans = wo.decode_read_limit_state_answer(meta, values)
    return Ok(RunLimitState(max_open=ans.max_open, initial_max_open=ans.initial_max_open, when_full=WhenFull(ans.when_full)))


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
        wire_key = wo.ListLimitRunsReqKeyInputValue(value=encode_value(key))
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


def _decode_run_summary(item: Any) -> RunSummary:
    run_id: TaskRunId | WorkflowRunId = (
        TaskRunId._from_uuid(item.run.id) if item.run.kind == 'task' else WorkflowRunId._from_uuid(item.run.id)
    )
    state: TaskRunStateCode | WorkflowRunStateCode = (
        TaskRunStateCode(item.state.state)
        if type(item.state).__name__.endswith('Task')
        else WorkflowRunStateCode(item.state.state)
    )
    quar: Quarantine | None = None
    if item.quarantine is not None:
        q = item.quarantine
        quar = Quarantine(
            id=QuarantineId._from_parts(q.id, item.run.id if item.run.kind == 'workflow' else None),
            reason=QuarantineReason(q.reason),
            detail=q.detail,
            since=q.since,
        )
    return RunSummary(
        run=run_id,
        name=item.name,
        workflow_version=item.workflow_version,
        state=state,
        sent_at=item.sent_at,
        end=None if item.end is None else RunEndKind(item.end),
        quarantine=quar,
    )


def _parse_feed_pos_trusted(text: str) -> FeedPosition:
    parsed = FeedPosition.parse(text)
    if isinstance(parsed, Ok):
        return parsed.value
    raise HorsiesDefect('wire.feed_position', f'core returned unparseable feed position {text!r}')


def decode_list_limit_runs_reply(answered: bool, meta: bytes, values: bytes) -> Any:
    if not answered:
        return decode_refusal(meta)
    ans = wo.decode_list_limit_runs_answer(meta, values)
    items = tuple(_decode_run_summary(r.summary) for r in ans.runs)
    nxt = None if ans.next is None else PageCursor._from_raw(ans.next)
    return Ok(RunPage(items, nxt, _parse_feed_pos_trusted(ans.position), False))


def build_register_feed_call(name: str, *, start: FeedStart | FeedPosition, max_lag: timedelta) -> tuple[bytes, bytes]:
    wire_start: wo.RegisterFeedReaderReqStart
    if start is FeedStart.NOW:
        wire_start = wo.RegisterFeedReaderReqStartNow()
    elif start is FeedStart.OLDEST:
        wire_start = wo.RegisterFeedReaderReqStartOldest()
    else:
        wire_start = wo.RegisterFeedReaderReqStartAfter(position=start.to_text())
    return wo.encode_register_feed_reader(wo.RegisterFeedReaderReq(name=name, start=wire_start, max_lag=max_lag))


def decode_register_feed_reply(answered: bool, meta: bytes, values: bytes) -> Any:
    if not answered:
        return decode_refusal(meta)
    ans = wo.decode_register_feed_reader_answer(meta, values)
    return Ok(FeedReaderRegistered(position=_parse_feed_pos_trusted(ans.position), already_registered=ans.already_registered))


def decode_unregister_feed_reply(answered: bool, meta: bytes, values: bytes) -> Any:
    if not answered:
        return decode_refusal(meta)
    ans = wo.decode_unregister_feed_reader_answer(meta, values)
    return Ok(FeedReaderRemoved(already_absent=ans.already_absent))


def decode_read_feed_reply(answered: bool, meta: bytes, values: bytes) -> Any:
    if not answered:
        return decode_refusal(meta)
    ans = wo.decode_read_feed_answer(meta, values)
    if isinstance(ans, wo.ReadFeedAnsEmpty):
        return FeedEmpty(position=_parse_feed_pos_trusted(ans.position))
    events: tuple[EventAtPosition[FeedEvent], ...] = tuple(
        EventAtPosition(decode_feed_event_raw(it.notice), _parse_feed_pos_trusted(it.position), it.at)
        for it in ans.events
    )
    return Ok(FeedWindow(events=events, last_position=_parse_feed_pos_trusted(ans.last_position)))


def decode_feed_position_reply(answered: bool, meta: bytes, values: bytes) -> Any:
    if not answered:
        return decode_refusal(meta)
    return Ok(_parse_feed_pos_trusted(wo.decode_read_feed_position_answer(meta, values)))


def build_list_runs_call(run_filter: RunFilter, *, page_size: int, after: PageCursor | None) -> tuple[bytes, bytes]:
    req = wo.ListRunsReq(
        filter=run_filter._wire_filter,
        page_size=page_size,
        after=None if after is None else after.to_text(),
    )
    return wo.encode_list_runs(req)


def decode_list_runs_reply(answered: bool, meta: bytes, values: bytes) -> Any:
    if not answered:
        return decode_refusal(meta)
    ans = wo.decode_list_runs_answer(meta, values)
    items = tuple(_decode_run_summary(it) for it in ans.items)
    nxt = None if ans.next_page is None else PageCursor._from_raw(ans.next_page)
    return Ok(RunPage(items, nxt, _parse_feed_pos_trusted(ans.position), ans.scan == 'SCAN_LIMIT_REACHED'))


def _parse_worker_id_trusted(text: str) -> WorkerId:
    parsed = WorkerId.parse(text)
    if isinstance(parsed, Ok):
        return parsed.value
    raise HorsiesDefect('wire.worker_id', f'core returned unparseable worker id {text!r}')


def _worker_state_code(st: object) -> WorkerStateCode:
    name = type(st).__name__
    if name.endswith('Live'):
        return WorkerStateCode.LIVE
    if name.endswith('DrainRequested'):
        return WorkerStateCode.DRAIN_REQUESTED
    return WorkerStateCode.DECLARED_DEAD


def decode_health_reply(answered: bool, meta: bytes, values: bytes) -> Any:
    if not answered:
        return decode_refusal(meta)
    ans = wo.decode_read_health_answer(meta, values)
    workers: list[WorkerFacts | WorkerWithoutSnapshot] = []
    for item in ans.workers.workers:
        if isinstance(item, wo.ReadHealthAnsWorkersWorkersItemReported):
            w = item.worker
            s = w.snapshot
            seats_total = s.seats.isolated + s.seats.shared_async + s.seats.shared_thread
            children = tuple(
                ChildProcessFacts(
                    pid=cp.pid,
                    mode=ExecutionKind(cp.mode),
                    state=cp.state,
                    occupants=cp.occupants,
                    stuck=cp.stuck_occupants,
                )
                for cp in s.child_processes
            )
            workers.append(
                WorkerFacts(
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
                )
            )
        else:
            w2 = item.worker
            workers.append(
                WorkerWithoutSnapshot(
                    id=_parse_worker_id_trusted(w2.id),
                    state=_worker_state_code(w2.state),
                    started_at=w2.started_at,
                    last_beat_at=w2.last_beat_at,
                )
            )
    checks = tuple(
        HealthCheck(name=HealthCheckName(c.name), status=HealthCheckStatus(c.status), detail=c.detail)
        for c in ans.checks
    )
    return Ok(HealthReport(workers=tuple(workers), checks=checks))


def decode_registered_workflow_reply(answered: bool, meta: bytes, values: bytes) -> Any:
    if not answered:
        return decode_refusal(meta)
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
    return Ok(RegisteredWorkflow(name=ans.name, versions=versions))


def decode_database_time_reply(answered: bool, meta: bytes, values: bytes) -> Any:
    if not answered:
        return decode_refusal(meta)
    return Ok(wo.decode_read_database_time_answer(meta, values))


def decode_check_live_reply(answered: bool, meta: bytes, values: bytes) -> Any:
    from horsies._app import CheckPassed, ConfigProblem, LiveCheckProblems

    if not answered:
        return decode_refusal(meta)
    ans = wo.decode_check_live_answer(meta, values)
    if isinstance(ans, wo.CheckLiveAnsPassed):
        return Ok(CheckPassed(definitions=ans.definitions, builders_run=ans.builders_run))
    probs = tuple(
        ConfigProblem(code=CheckProblemCode(p.code), severity=p.severity, subject=p.subject, detail=p.detail)
        for p in ans.problems
    )
    if not probs:
        return Ok(CheckPassed(definitions=0, builders_run=0))
    return LiveCheckProblems(problems=(probs[0], *probs[1:]))


def decode_replay_test_reply(answered: bool, meta: bytes, values: bytes) -> Any:
    from horsies._app import (
        NoStepReached,
        ReplayCouldNotTestGroup,
        ReplayCouldNotTestReason,
        ReplayQuarantineGroup,
        ReplayReport,
    )

    if not answered:
        return decode_refusal(meta)
    ans = wo.decode_replay_test_answer(meta, values)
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
            step=NoStepReached()
            if isinstance(c.step, wo.ReplayTestAnsCouldNotTestItemStepNoStepReached)
            else c.step.number,
            reason=ReplayCouldNotTestReason(c.reason),
            runs=tuple(WorkflowRunId._from_uuid(u) for u in c.runs),
            total=c.total,
        )
        for c in ans.could_not_test
    )
    return Ok(ReplayReport(tested=ans.tested, not_tested=ans.not_tested, groups=groups, could_not_test=could_not))
