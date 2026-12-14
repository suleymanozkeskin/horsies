"""Wire encoders and decoders for send, start, batch, rerun, signal, caller-tx, repeat, and attempt ops."""
# pyright: reportPrivateUsage=false

from __future__ import annotations

import uuid
from collections.abc import Callable, Sequence
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any, Literal, assert_never, cast

from horsies._catalog import wire_ops as wo
from horsies._results import (
    CallName,
    HorsiesDefect,
    InvalidCall,
    Ok,
    OutcomeUnknown,
    RefusalCode,
    RefusalSubject,
    RunEndKind,
)
from horsies._runs import (
    BatchSent,
    CallNotCommitted,
    CallNotCommittedYet,
    CallNotYetApplied,
    CommandAlreadyInTargetState,
    CommandCommitted,
    EndRequestRecorded,
    FiredRun,
    KeyedRun,
    MaxOpenChanged,
    NoKeyRow,
    NotPublishedYet,
    Repaired,
    Sent,
    SignalAwaitingReply,
    SignalDelivery,
    SignalSent,
    Started,
    TaskRunId,
    TaskRunRef,
    VersionMoveRecorded,
    WorkflowRunId,
    WorkflowRunRef,
)
from horsies.core.codec import (
    SIGNAL_NAME_ATTR,
    CodecError,
    decode_bytes,
    encode_value,
    extract_signal_reply_type,
    is_never_type,
    make_encoded_value,
)
from horsies.core.refusals import decode_refusal

if TYPE_CHECKING:
    from horsies._app import DeferredCall, ScheduleCreated, SendItem, StartItem
    from horsies._context import SignaledOrStarted
    from horsies._definitions import (
        Deadline,
        KeyedRunLimit,
        Once,
        PublishedValue,
        Queue,
        Retention,
        RunLimit,
        Signal,
        Task,
        Workflow,
    )


def _encode_ret[D, F](retention: Retention, days_cls: type[D], forever_cls: type[F]) -> D | F:
    if retention._days is None:
        return forever_cls()
    return days_cls(days=retention._days)  # type: ignore[call-arg]


def _encode_due[N, A, D](delay: timedelta | datetime | None, now_cls: type[N], at_cls: type[A], after_cls: type[D]) -> N | A | D:
    if delay is None:
        return now_cls()
    if isinstance(delay, timedelta):
        return after_cls(delay=delay)  # type: ignore[call-arg]
    return at_cls(at=delay)  # type: ignore[call-arg]


def _encode_task_deadline[A, D](
    deadline: Deadline | None, at_cls: type[A], after_cls: type[D]
) -> A | D | None:
    if deadline is None:
        return None
    scope: Literal['first_attempt', 'every_attempt'] = (
        'first_attempt' if deadline._scope == 'FIRST_ATTEMPT' else 'every_attempt'
    )
    if isinstance(deadline._start_by, timedelta):
        return after_cls(after=deadline._start_by, scope=scope)  # type: ignore[call-arg]
    return at_cls(at=deadline._start_by, scope=scope)  # type: ignore[call-arg]


def _encode_wf_deadline[O, A, D](
    deadline: timedelta | datetime | None, of_ver_cls: type[O], at_cls: type[A], after_cls: type[D]
) -> O | A | D:
    if deadline is None:
        return of_ver_cls()
    if isinstance(deadline, timedelta):
        return after_cls(after=deadline)  # type: ignore[call-arg]
    return at_cls(at=deadline)  # type: ignore[call-arg]


def _encode_once[K, W, F](key: Once | None, key_cls: type[K], win_cls: type[W], forever_cls: type[F]) -> K | None:
    if key is None:
        return None
    keep: W | F = forever_cls() if key._keep is None else win_cls(keep=key._keep)  # type: ignore[call-arg]
    return key_cls(key=key._key, keep=keep)  # type: ignore[call-arg]


def _encode_run_limit[W, I, C](
    run_limit: RunLimit | KeyedRunLimit | None,
    input_val: object,
    whole_cls: type[W],
    field_cls: type[I],
    creating_cls: type[C],
) -> W | I | C | None:
    from horsies._definitions import RunLimit

    if run_limit is None:
        return None
    if isinstance(run_limit, RunLimit):
        return whole_cls(limit=run_limit._name)  # type: ignore[call-arg]
    if run_limit._scope == 'CREATING_RUN':
        return creating_cls(limit=run_limit._limit._name)  # type: ignore[call-arg]
    if run_limit._field is not None and run_limit._key_fn is not None:
        key_val = run_limit._key_fn(input_val)
        return field_cls(limit=run_limit._limit._name, field=run_limit._field, value=encode_value(key_val))  # type: ignore[call-arg]
    return None


def _input_invalid(call: CallName, field: str, err: Exception) -> InvalidCall:
    return InvalidCall(
        code=cast('Any', RefusalCode.INPUT_REFUSED),
        field=field,
        subject=RefusalSubject(call=call, target=None),
        detail=str(err),
    )


def _signal_delivery_from_wire(delivery: object) -> SignalDelivery:
    name = type(delivery).__name__
    if name.endswith('Delivered'):
        return SignalDelivery.DELIVERED
    return SignalDelivery.BUFFERED


def _build_signal_obj(
    run_id: WorkflowRunId,
    delivery: SignalDelivery,
    buffered: int | None,
    signal_seq: int,
    reply_tp: object,
    retention_class_id: int,
    dedup_digest: uuid.UUID,
) -> SignalSent | SignalAwaitingReply[Any]:
    if not is_never_type(reply_tp):
        return SignalAwaitingReply[Any](run_id, delivery, buffered, signal_seq, reply_tp, retention_class_id, dedup_digest)
    return SignalSent(run_id, delivery, buffered, signal_seq, retention_class_id, dedup_digest)


# --- Send / Start / Batch / Rerun / Signal / Key lookups


def build_send_task_call(
    task: Task[Any, Any, Any],
    input_val: object,
    *,
    key: Once | None,
    deadline: Deadline | None,
    delay: timedelta | datetime | None,
    priority: int | None,
    retention: Retention | None,
    queue: Queue | None,
) -> tuple[bytes, bytes] | InvalidCall:
    try:
        plain_input = encode_value(input_val)
        rl = _encode_run_limit(
            task._run_limit,
            input_val,
            wo.SendTaskReqItemRunLimitWhole,
            wo.SendTaskReqItemRunLimitInputField,
            wo.SendTaskReqItemRunLimitCreatingRun,
        )
    except (CodecError, ValueError, TypeError) as err:
        return _input_invalid(CallName.SEND, 'input', err)
    ret = retention if retention is not None else task._retention
    req = wo.SendTaskReq(
        task=wo.SendTaskReqTask(name=task.name),
        trace=None,
        item=wo.SendTaskReqItem(
            input=plain_input,
            priority=priority,
            queue=queue.name if queue is not None else None,
            retention=_encode_ret(ret, wo.SendTaskReqItemRetentionDays, wo.SendTaskReqItemRetentionForever),
            due=_encode_due(delay, wo.SendTaskReqItemDueNow, wo.SendTaskReqItemDueAt, wo.SendTaskReqItemDueAfter),
            deadline=_encode_task_deadline(deadline, wo.SendTaskReqItemDeadlineAt, wo.SendTaskReqItemDeadlineAfterDue),
            key=_encode_once(key, wo.SendTaskReqItemKey, wo.SendTaskReqItemKeyKeepWindow, wo.SendTaskReqItemKeyKeepForever),
            run_limit=rl,
        ),
    )
    return wo.encode_send_task(req)


def decode_send_task_reply(
    answered: bool, meta: bytes, values: bytes, task: Task[Any, Any, Any]
) -> Any:
    if not answered:
        return decode_refusal(meta, lost_decoder=lambda raw: decode_repeat_task_send(raw, task))
    ans = wo.decode_send_task_answer(meta, values)
    item = ans.item
    if isinstance(item, wo.SendTaskAnsItemSent):
        return Ok(Sent(task.ref(TaskRunId._from_uuid(item.run)), False))
    return Ok(Sent(task.ref(TaskRunId._from_uuid(item.run)), True))


def build_send_batch_call(task: Task[Any, Any, Any], items: Sequence[SendItem[Any]]) -> tuple[bytes, bytes] | InvalidCall:
    wire_items: list[wo.SendTaskBatchReqItemsItem] = []
    for it in items:
        try:
            plain_input = encode_value(it._input)
            rl = _encode_run_limit(
                task._run_limit,
                it._input,
                wo.SendTaskBatchReqItemsItemRunLimitWhole,
                wo.SendTaskBatchReqItemsItemRunLimitInputField,
                wo.SendTaskBatchReqItemsItemRunLimitCreatingRun,
            )
        except (CodecError, ValueError, TypeError) as err:
            return _input_invalid(CallName.SEND_BATCH, 'items', err)
        ret = it._retention if it._retention is not None else task._retention
        wire_items.append(
            wo.SendTaskBatchReqItemsItem(
                input=plain_input,
                priority=it._priority,
                queue=it._queue.name if it._queue is not None else None,
                retention=_encode_ret(ret, wo.SendTaskBatchReqItemsItemRetentionDays, wo.SendTaskBatchReqItemsItemRetentionForever),
                due=_encode_due(it._delay, wo.SendTaskBatchReqItemsItemDueNow, wo.SendTaskBatchReqItemsItemDueAt, wo.SendTaskBatchReqItemsItemDueAfter),
                deadline=_encode_task_deadline(it._deadline, wo.SendTaskBatchReqItemsItemDeadlineAt, wo.SendTaskBatchReqItemsItemDeadlineAfterDue),
                key=_encode_once(it._key, wo.SendTaskBatchReqItemsItemKey, wo.SendTaskBatchReqItemsItemKeyKeepWindow, wo.SendTaskBatchReqItemsItemKeyKeepForever),
                run_limit=rl,
            )
        )
    req = wo.SendTaskBatchReq(task=wo.SendTaskBatchReqTask(name=task.name), trace=None, items=wire_items)
    return wo.encode_send_task_batch(req)


def decode_send_batch_reply(answered: bool, meta: bytes, values: bytes, task: Task[Any, Any, Any]) -> Any:
    if not answered:
        return decode_refusal(meta, lost_decoder=lambda raw: _decode_repeat_task_batch(raw, task))
    ans = wo.decode_send_task_batch_answer(meta, values)
    out = tuple(
        Sent(task.ref(TaskRunId._from_uuid(it.run)), isinstance(it, wo.SendTaskBatchAnsItemsItemReplayed))
        for it in ans.items
    )
    return Ok(BatchSent(out))


def build_start_workflow_call(
    workflow: Workflow[Any, Any, Any],
    input_val: object,
    *,
    key: Once | None,
    deadline: timedelta | None,
    delay: timedelta | datetime | None,
    priority: int | None,
    retention: Retention | None,
) -> tuple[bytes, bytes] | InvalidCall:
    try:
        plain_input = encode_value(input_val)
        rl = _encode_run_limit(
            workflow._run_limit,
            input_val,
            wo.StartWorkflowReqItemRunLimitWhole,
            wo.StartWorkflowReqItemRunLimitInputField,
            wo.StartWorkflowReqItemRunLimitCreatingRun,
        )
    except (CodecError, ValueError, TypeError) as err:
        return _input_invalid(CallName.START, 'input', err)
    ret = retention if retention is not None else workflow._retention
    req = wo.StartWorkflowReq(
        workflow=wo.StartWorkflowReqWorkflow(name=workflow.name, version=workflow.version),
        trace=None,
        item=wo.StartWorkflowReqItem(
            input=plain_input,
            priority=priority,
            retention=_encode_ret(ret, wo.StartWorkflowReqItemRetentionDays, wo.StartWorkflowReqItemRetentionForever),
            due=_encode_due(delay, wo.StartWorkflowReqItemDueNow, wo.StartWorkflowReqItemDueAt, wo.StartWorkflowReqItemDueAfter),
            deadline=_encode_wf_deadline(deadline, wo.StartWorkflowReqItemDeadlineOfVersion, wo.StartWorkflowReqItemDeadlineAt, wo.StartWorkflowReqItemDeadlineAfterDue),
            key=_encode_once(key, wo.StartWorkflowReqItemKey, wo.StartWorkflowReqItemKeyKeepWindow, wo.StartWorkflowReqItemKeyKeepForever),
            run_limit=rl,
        ),
    )
    return wo.encode_start_workflow(req)


def decode_start_workflow_reply(answered: bool, meta: bytes, values: bytes, workflow: Workflow[Any, Any, Any]) -> Any:
    if not answered:
        return decode_refusal(meta, lost_decoder=lambda raw: decode_repeat_workflow_start(raw, workflow))
    ans = wo.decode_start_workflow_answer(meta, values)
    item = ans.answer.item
    replayed = isinstance(item, wo.StartWorkflowAnsAnswerItemReplayed)
    return Ok(Started(workflow.ref(WorkflowRunId._from_uuid(item.run)), replayed))


def build_start_batch_call(workflow: Workflow[Any, Any, Any], items: Sequence[StartItem[Any]]) -> tuple[bytes, bytes] | InvalidCall:
    wire_items: list[wo.StartWorkflowBatchReqItemsItem] = []
    for it in items:
        try:
            plain_input = encode_value(it._input)
            rl = _encode_run_limit(
                workflow._run_limit,
                it._input,
                wo.StartWorkflowBatchReqItemsItemRunLimitWhole,
                wo.StartWorkflowBatchReqItemsItemRunLimitInputField,
                wo.StartWorkflowBatchReqItemsItemRunLimitCreatingRun,
            )
        except (CodecError, ValueError, TypeError) as err:
            return _input_invalid(CallName.START_BATCH, 'items', err)
        ret = it._retention if it._retention is not None else workflow._retention
        wire_items.append(
            wo.StartWorkflowBatchReqItemsItem(
                input=plain_input,
                priority=it._priority,
                retention=_encode_ret(ret, wo.StartWorkflowBatchReqItemsItemRetentionDays, wo.StartWorkflowBatchReqItemsItemRetentionForever),
                due=_encode_due(it._delay, wo.StartWorkflowBatchReqItemsItemDueNow, wo.StartWorkflowBatchReqItemsItemDueAt, wo.StartWorkflowBatchReqItemsItemDueAfter),
                deadline=_encode_wf_deadline(it._deadline, wo.StartWorkflowBatchReqItemsItemDeadlineOfVersion, wo.StartWorkflowBatchReqItemsItemDeadlineAt, wo.StartWorkflowBatchReqItemsItemDeadlineAfterDue),
                key=_encode_once(it._key, wo.StartWorkflowBatchReqItemsItemKey, wo.StartWorkflowBatchReqItemsItemKeyKeepWindow, wo.StartWorkflowBatchReqItemsItemKeyKeepForever),
                run_limit=rl,
            )
        )
    req = wo.StartWorkflowBatchReq(
        workflow=wo.StartWorkflowBatchReqWorkflow(name=workflow.name, version=workflow.version),
        trace=None,
        items=wire_items,
    )
    return wo.encode_start_workflow_batch(req)


def decode_start_batch_reply(answered: bool, meta: bytes, values: bytes, workflow: Workflow[Any, Any, Any]) -> Any:
    if not answered:
        return decode_refusal(meta, lost_decoder=lambda raw: _decode_repeat_wf_batch(raw, workflow))
    ans = wo.decode_start_workflow_batch_answer(meta, values)
    out = tuple(
        Started(workflow.ref(WorkflowRunId._from_uuid(it.run)), isinstance(it, wo.StartWorkflowBatchAnsAnswerItemsItemReplayed))
        for it in ans.answer.items
    )
    return Ok(BatchSent(out))


def build_signal_call(
    run: WorkflowRunRef[object, object, object],
    payload: Signal[Any],
    *,
    match_key: str | None,
    dedup_key: str | None,
) -> tuple[bytes, bytes] | InvalidCall:
    sig_name = getattr(type(payload), SIGNAL_NAME_ATTR, None)
    if not isinstance(sig_name, str):
        return _input_invalid(CallName.SIGNAL, 'payload', ValueError('signal payload is not decorated with @horsies.signal'))
    try:
        raw_payload = encode_value(payload)
    except (CodecError, ValueError, TypeError) as err:
        return _input_invalid(CallName.SIGNAL, 'payload', err)
    req = wo.SignalWorkflowReq(
        run=run.id._uuid,
        workflow=run.workflow_name,
        signal=wo.SignalWorkflowReqSignal(
            name=sig_name,
            payload=raw_payload,
            match_key=match_key,
            dedup_key=dedup_key,
        ),
    )
    return wo.encode_signal_workflow(req)


def decode_signal_reply(
    answered: bool,
    meta: bytes,
    values: bytes,
    run: WorkflowRunRef[object, object, object],
    payload: Signal[Any],
) -> Any:
    reply_tp = extract_signal_reply_type(type(payload))
    if not answered:
        return decode_refusal(meta, lost_decoder=lambda raw: _decode_repeat_signal(raw, run.id, reply_tp))
    ans = wo.decode_signal_workflow_answer(meta, values)
    return Ok(_signal_from_wire_ans(ans, run.id, reply_tp))


def _signal_from_wire_ans(ans: Any, run_id: WorkflowRunId, reply_tp: object) -> SignalSent | SignalAwaitingReply[Any]:
    name = type(ans).__name__
    rc_id = ans.sent.receiver.retention_class_id
    dd = ans.sent.dedup_digest
    if name.endswith('Accepted'):
        return _build_signal_obj(run_id, _signal_delivery_from_wire(ans.delivery), ans.buffered, ans.signal_seq, reply_tp, rc_id, dd)
    if name.endswith('AlreadyApplied'):
        return _build_signal_obj(
            run_id, _signal_delivery_from_wire(ans.delivery), getattr(ans, 'buffered', None), ans.signal_seq, reply_tp, rc_id, dd
        )
    return _build_signal_obj(run_id, SignalDelivery.DUPLICATE, None, ans.signal_seq, reply_tp, rc_id, dd)


def build_signal_or_start_call(
    workflow: Workflow[Any, Any, Any],
    input_val: object,
    payload: Signal[Any],
    *,
    key: Once,
    match_key: str | None,
    dedup_key: str | None,
) -> tuple[bytes, bytes] | InvalidCall:
    sig_name = getattr(type(payload), SIGNAL_NAME_ATTR, None)
    if not isinstance(sig_name, str):
        return _input_invalid(CallName.SIGNAL_OR_START, 'payload', ValueError('signal payload is not decorated with @horsies.signal'))
    try:
        plain_input = encode_value(input_val)
        raw_payload = encode_value(payload)
        rl = _encode_run_limit(
            workflow._run_limit,
            input_val,
            wo.SignalOrStartWorkflowReqItemRunLimitWhole,
            wo.SignalOrStartWorkflowReqItemRunLimitInputField,
            wo.SignalOrStartWorkflowReqItemRunLimitCreatingRun,
        )
    except (CodecError, ValueError, TypeError) as err:
        return _input_invalid(CallName.SIGNAL_OR_START, 'input', err)
    req = wo.SignalOrStartWorkflowReq(
        workflow=wo.SignalOrStartWorkflowReqWorkflow(name=workflow.name, version=workflow.version),
        trace=None,
        item=wo.SignalOrStartWorkflowReqItem(
            input=plain_input,
            priority=None,
            retention=_encode_ret(workflow._retention, wo.SignalOrStartWorkflowReqItemRetentionDays, wo.SignalOrStartWorkflowReqItemRetentionForever),
            due=wo.SignalOrStartWorkflowReqItemDueNow(),
            deadline=wo.SignalOrStartWorkflowReqItemDeadlineOfVersion(),
            key=_encode_once(key, wo.SignalOrStartWorkflowReqItemKey, wo.SignalOrStartWorkflowReqItemKeyKeepWindow, wo.SignalOrStartWorkflowReqItemKeyKeepForever),
            run_limit=rl,
        ),
        signal=wo.SignalOrStartWorkflowReqSignal(
            name=sig_name,
            payload=raw_payload,
            match_key=match_key,
            dedup_key=dedup_key,
        ),
    )
    return wo.encode_signal_or_start_workflow(req)


def decode_signal_or_start_reply(
    answered: bool,
    meta: bytes,
    values: bytes,
    workflow: Workflow[Any, Any, Any],
    payload: Signal[Any],
) -> Any:
    reply_tp = extract_signal_reply_type(type(payload))
    if not answered:
        return decode_refusal(meta, lost_decoder=lambda raw: _decode_repeat_sos(raw, workflow, reply_tp))
    ans = wo.decode_signal_or_start_workflow_answer(meta, values)
    return Ok(_sos_from_wire_ans(ans, workflow, reply_tp))


def _sos_from_wire_ans(ans: Any, workflow: Workflow[Any, Any, Any], reply_tp: object) -> SignaledOrStarted[Any, Any]:
    from horsies._context import SignaledOrStarted

    wf_id = WorkflowRunId._from_uuid(ans.run)
    if type(ans).__name__.endswith('StartedWithSignal'):
        sig_obj = _build_signal_obj(
            wf_id,
            _signal_delivery_from_wire(ans.delivery),
            ans.buffered,
            ans.signal_seq,
            reply_tp,
            ans.sent.receiver.retention_class_id,
            ans.sent.dedup_digest,
        )
        return SignaledOrStarted(workflow.ref(wf_id), True, sig_obj)
    sig_obj = _signal_from_wire_ans(ans.signal, wf_id, reply_tp)
    return SignaledOrStarted(workflow.ref(wf_id), False, sig_obj)


def build_rerun_call(
    source: TaskRunRef[Any, Any, Any] | WorkflowRunRef[Any, Any, Any],
    *,
    reason: str,
    key: Once | None,
) -> tuple[bytes, bytes]:
    if isinstance(source, TaskRunRef):
        req = wo.RerunTaskRunReq(
            source=source.id._uuid,
            reason=reason,
            key=_encode_once(key, wo.RerunTaskRunReqKey, wo.RerunTaskRunReqKeyKeepWindow, wo.RerunTaskRunReqKeyKeepForever),
            trace=None,
        )
        return wo.encode_rerun_task_run(req)
    wf_req = wo.RerunWorkflowRunReq(
        source=source.id._uuid,
        reason=reason,
        key=_encode_once(key, wo.RerunWorkflowRunReqKey, wo.RerunWorkflowRunReqKeyKeepWindow, wo.RerunWorkflowRunReqKeyKeepForever),
        trace=None,
    )
    return wo.encode_rerun_workflow_run(wf_req)


def _ref_for_rerun_task(source: TaskRunRef[Any, Any, Any], new_id: uuid.UUID) -> TaskRunRef[Any, Any, Any]:
    return TaskRunRef(TaskRunId._from_uuid(new_id), source.task_name, source._definition)


def _ref_for_rerun_wf(source: WorkflowRunRef[Any, Any, Any], new_id: uuid.UUID) -> WorkflowRunRef[Any, Any, Any]:
    return WorkflowRunRef(WorkflowRunId._from_uuid(new_id), source.workflow_name, source.workflow_version, source._definition)


def decode_rerun_reply(
    answered: bool,
    meta: bytes,
    values: bytes,
    source: TaskRunRef[Any, Any, Any] | WorkflowRunRef[Any, Any, Any],
) -> Any:
    if isinstance(source, TaskRunRef):
        if not answered:
            return decode_refusal(meta, lost_decoder=lambda raw: _decode_repeat_task_rerun(raw, source))
        ans = wo.decode_rerun_task_run_answer(meta, values)
        if isinstance(ans, wo.RerunTaskRunAnsEnqueued):
            return Ok(Sent(_ref_for_rerun_task(source, ans.run), False))
        if isinstance(ans, wo.RerunTaskRunAnsKeyReplayed):
            return Ok(Sent(_ref_for_rerun_task(source, ans.run), True))
        return Ok(Sent(_ref_for_rerun_task(source, ans.run), ans.replayed))
    if not answered:
        return decode_refusal(meta, lost_decoder=lambda raw: _decode_repeat_wf_rerun(raw, source))
    wf_ans = wo.decode_rerun_workflow_run_answer(meta, values).answer
    if isinstance(wf_ans, wo.RerunWorkflowRunAnsAnswerStarted):
        return Ok(Started(_ref_for_rerun_wf(source, wf_ans.run), False))
    if isinstance(wf_ans, wo.RerunWorkflowRunAnsAnswerKeyReplayed):
        return Ok(Started(_ref_for_rerun_wf(source, wf_ans.run), True))
    return Ok(Started(_ref_for_rerun_wf(source, wf_ans.run), wf_ans.replayed))


def build_run_for_key_call(definition: Task[Any, Any, Any] | Workflow[Any, Any, Any], key: str) -> tuple[bytes, bytes]:
    from horsies._definitions import Task

    if isinstance(definition, Task):
        return wo.encode_task_run_for_key(wo.TaskRunForKeyReq(task=definition.name, key=key))
    return wo.encode_workflow_run_for_key(wo.WorkflowRunForKeyReq(workflow=definition.name, key=key))


def decode_run_for_key_reply(
    answered: bool,
    meta: bytes,
    values: bytes,
    definition: Task[Any, Any, Any] | Workflow[Any, Any, Any],
) -> Any:
    from horsies._definitions import Task

    if not answered:
        return decode_refusal(meta)
    if isinstance(definition, Task):
        ans = wo.decode_task_run_for_key_answer(meta, values)
        if isinstance(ans, wo.TaskRunForKeyAnsNoKeyRow):
            return NoKeyRow()
        return Ok(KeyedRun(definition.ref(TaskRunId._from_uuid(ans.run)), None if ans.end is None else RunEndKind(ans.end)))
    wf_ans = wo.decode_workflow_run_for_key_answer(meta, values)
    if isinstance(wf_ans, wo.WorkflowRunForKeyAnsNoKeyRow):
        return NoKeyRow()
    return Ok(KeyedRun(definition.ref(WorkflowRunId._from_uuid(wf_ans.run)), None if wf_ans.end is None else RunEndKind(wf_ans.end)))


# --- Caller transactions and DeferredCall / call_answer


def _make_deferred[S](text: str, decoder: Callable[[wo.CallAnswerAnsAppliedOutcome], S] | None) -> DeferredCall[S, Any]:
    from horsies._app import DeferredCall

    return DeferredCall(text, decoder)


def _decode_deferred_task_send(out: wo.CallAnswerAnsAppliedOutcome, task: Task[Any, Any, Any]) -> Sent[TaskRunRef[Any, Any, Any]]:
    if isinstance(out, wo.CallAnswerAnsAppliedOutcomeTaskSent):
        return Sent(task.ref(TaskRunId._from_uuid(out.run)), False)
    if isinstance(out, wo.CallAnswerAnsAppliedOutcomeTaskKeyReplayed):
        return Sent(task.ref(TaskRunId._from_uuid(out.run)), True)
    raise HorsiesDefect('call_answer', f'unexpected outcome {type(out).__name__} for task send')


def _decode_deferred_task_batch(out: wo.CallAnswerAnsAppliedOutcome, task: Task[Any, Any, Any]) -> BatchSent[Sent[TaskRunRef[Any, Any, Any]]]:
    if isinstance(out, wo.CallAnswerAnsAppliedOutcomeTaskBatchApplied):
        return BatchSent(tuple(Sent(task.ref(TaskRunId._from_uuid(it.run)), it.replayed) for it in out.items))
    raise HorsiesDefect('call_answer', f'unexpected outcome {type(out).__name__} for task batch')


def _decode_deferred_wf_start(out: wo.CallAnswerAnsAppliedOutcome, wf: Workflow[Any, Any, Any]) -> Started[WorkflowRunRef[Any, Any, Any]]:
    if isinstance(out, wo.CallAnswerAnsAppliedOutcomeWorkflowStarted):
        return Started(wf.ref(WorkflowRunId._from_uuid(out.run)), False)
    if isinstance(out, wo.CallAnswerAnsAppliedOutcomeWorkflowKeyReplayed):
        return Started(wf.ref(WorkflowRunId._from_uuid(out.run)), True)
    raise HorsiesDefect('call_answer', f'unexpected outcome {type(out).__name__} for workflow start')


def _decode_deferred_wf_batch(out: wo.CallAnswerAnsAppliedOutcome, wf: Workflow[Any, Any, Any]) -> BatchSent[Started[WorkflowRunRef[Any, Any, Any]]]:
    if isinstance(out, wo.CallAnswerAnsAppliedOutcomeWorkflowBatchApplied):
        return BatchSent(tuple(Started(wf.ref(WorkflowRunId._from_uuid(it.run)), it.replayed) for it in out.items))
    raise HorsiesDefect('call_answer', f'unexpected outcome {type(out).__name__} for workflow batch')


def _decode_deferred_task_rerun(out: wo.CallAnswerAnsAppliedOutcome, src: TaskRunRef[Any, Any, Any]) -> Sent[TaskRunRef[Any, Any, Any]]:
    if isinstance(out, wo.CallAnswerAnsAppliedOutcomeTaskRerunApplied):
        return Sent(_ref_for_rerun_task(src, out.run), False)
    if isinstance(out, wo.CallAnswerAnsAppliedOutcomeTaskKeyReplayed):
        return Sent(_ref_for_rerun_task(src, out.run), True)
    raise HorsiesDefect('call_answer', f'unexpected outcome {type(out).__name__} for task rerun')


def _decode_deferred_wf_rerun(out: wo.CallAnswerAnsAppliedOutcome, src: WorkflowRunRef[Any, Any, Any]) -> Started[WorkflowRunRef[Any, Any, Any]]:
    if isinstance(out, wo.CallAnswerAnsAppliedOutcomeWorkflowRerunApplied):
        return Started(_ref_for_rerun_wf(src, out.run), False)
    if isinstance(out, wo.CallAnswerAnsAppliedOutcomeWorkflowKeyReplayed):
        return Started(_ref_for_rerun_wf(src, out.run), True)
    raise HorsiesDefect('call_answer', f'unexpected outcome {type(out).__name__} for workflow rerun')


def _decode_deferred_signal(out: wo.CallAnswerAnsAppliedOutcome, run_id: WorkflowRunId, reply_tp: object) -> SignalSent | SignalAwaitingReply[Any]:
    if isinstance(out, wo.CallAnswerAnsAppliedOutcomeSignalSent):
        return _signal_from_wire_ans(out.answer, run_id, reply_tp)
    raise HorsiesDefect('call_answer', f'unexpected outcome {type(out).__name__} for signal')


def _decode_deferred_sos(out: wo.CallAnswerAnsAppliedOutcome, wf: Workflow[Any, Any, Any], reply_tp: object) -> SignaledOrStarted[Any, Any]:
    from horsies._context import SignaledOrStarted

    if isinstance(out, wo.CallAnswerAnsAppliedOutcomeRunStartedWithSignal):
        wf_id = WorkflowRunId._from_uuid(out.run.run)
        sig_obj = _build_signal_obj(
            wf_id,
            _signal_delivery_from_wire(out.delivery),
            out.buffered,
            out.signal_seq,
            reply_tp,
            out.sent.receiver.retention_class_id,
            out.sent.dedup_digest,
        )
        return SignaledOrStarted(wf.ref(wf_id), True, sig_obj)
    if isinstance(out, wo.CallAnswerAnsAppliedOutcomeSignaledOpenRun):
        wf_id = WorkflowRunId._from_uuid(out.run.run)
        sig_obj = _signal_from_wire_ans(out.answer, wf_id, reply_tp)
        return SignaledOrStarted(wf.ref(wf_id), False, sig_obj)
    raise HorsiesDefect('call_answer', f'unexpected outcome {type(out).__name__} for signal_or_start')


def _encode_db[H, A](database: str | None, horsies_cls: type[H], app_cls: type[A]) -> H | A:
    if database is None:
        return horsies_cls()
    return app_cls(name=database)  # type: ignore[call-arg]


def build_send_in_caller_call(
    database: str | None,
    task: Task[Any, Any, Any],
    input_val: object,
    *,
    key: Once | None,
    deadline: Deadline | None,
    delay: timedelta | datetime | None,
    priority: int | None,
    retention: Retention | None,
    queue: Queue | None,
) -> tuple[bytes, bytes] | InvalidCall:
    try:
        plain_input = encode_value(input_val)
        rl = _encode_run_limit(
            task._run_limit,
            input_val,
            wo.SendTaskInCallerReqCallItemRunLimitWhole,
            wo.SendTaskInCallerReqCallItemRunLimitInputField,
            wo.SendTaskInCallerReqCallItemRunLimitCreatingRun,
        )
    except (CodecError, ValueError, TypeError) as err:
        return _input_invalid(CallName.SEND, 'input', err)
    ret = retention if retention is not None else task._retention
    req = wo.SendTaskInCallerReq(
        database=_encode_db(database, wo.SendTaskInCallerReqDatabaseHorsies, wo.SendTaskInCallerReqDatabaseApp),
        call=wo.SendTaskInCallerReqCall(
            task=wo.SendTaskInCallerReqCallTask(name=task.name),
            trace=None,
            item=wo.SendTaskInCallerReqCallItem(
                input=plain_input,
                priority=priority,
                queue=queue.name if queue is not None else None,
                retention=_encode_ret(ret, wo.SendTaskInCallerReqCallItemRetentionDays, wo.SendTaskInCallerReqCallItemRetentionForever),
                due=_encode_due(delay, wo.SendTaskInCallerReqCallItemDueNow, wo.SendTaskInCallerReqCallItemDueAt, wo.SendTaskInCallerReqCallItemDueAfter),
                deadline=_encode_task_deadline(deadline, wo.SendTaskInCallerReqCallItemDeadlineAt, wo.SendTaskInCallerReqCallItemDeadlineAfterDue),
                key=_encode_once(key, wo.SendTaskInCallerReqCallItemKey, wo.SendTaskInCallerReqCallItemKeyKeepWindow, wo.SendTaskInCallerReqCallItemKeyKeepForever),
                run_limit=rl,
            ),
        ),
    )
    return wo.encode_send_task_in_caller(req)


def decode_send_in_caller_reply(answered: bool, meta: bytes, values: bytes, task: Task[Any, Any, Any]) -> Any:
    if not answered:
        return decode_refusal(meta)
    ans = wo.decode_send_task_in_caller_answer(meta, values)
    if isinstance(ans, wo.SendTaskInCallerAnsHorsies):
        out = ans.outcome
        if isinstance(out, wo.SendTaskInCallerAnsHorsiesOutcomeWritten):
            replayed = isinstance(out.outcome, wo.SendTaskInCallerAnsHorsiesOutcomeWrittenOutcomeReplayed)
            return Ok(Sent(task.ref(TaskRunId._from_uuid(out.outcome.run)), replayed))
        return Ok(_make_deferred(out.call.text, lambda o: _decode_deferred_task_send(o, task)))
    return Ok(_make_deferred(ans.call.text, lambda o: _decode_deferred_task_send(o, task)))


def build_send_batch_in_caller_call(
    database: str | None, task: Task[Any, Any, Any], items: Sequence[SendItem[Any]]
) -> tuple[bytes, bytes] | InvalidCall:
    wire_items: list[wo.SendTaskBatchInCallerReqCallItemsItem] = []
    for it in items:
        try:
            plain_input = encode_value(it._input)
            rl = _encode_run_limit(
                task._run_limit,
                it._input,
                wo.SendTaskBatchInCallerReqCallItemsItemRunLimitWhole,
                wo.SendTaskBatchInCallerReqCallItemsItemRunLimitInputField,
                wo.SendTaskBatchInCallerReqCallItemsItemRunLimitCreatingRun,
            )
        except (CodecError, ValueError, TypeError) as err:
            return _input_invalid(CallName.SEND_BATCH, 'items', err)
        ret = it._retention if it._retention is not None else task._retention
        wire_items.append(
            wo.SendTaskBatchInCallerReqCallItemsItem(
                input=plain_input,
                priority=it._priority,
                queue=it._queue.name if it._queue is not None else None,
                retention=_encode_ret(ret, wo.SendTaskBatchInCallerReqCallItemsItemRetentionDays, wo.SendTaskBatchInCallerReqCallItemsItemRetentionForever),
                due=_encode_due(it._delay, wo.SendTaskBatchInCallerReqCallItemsItemDueNow, wo.SendTaskBatchInCallerReqCallItemsItemDueAt, wo.SendTaskBatchInCallerReqCallItemsItemDueAfter),
                deadline=_encode_task_deadline(it._deadline, wo.SendTaskBatchInCallerReqCallItemsItemDeadlineAt, wo.SendTaskBatchInCallerReqCallItemsItemDeadlineAfterDue),
                key=_encode_once(it._key, wo.SendTaskBatchInCallerReqCallItemsItemKey, wo.SendTaskBatchInCallerReqCallItemsItemKeyKeepWindow, wo.SendTaskBatchInCallerReqCallItemsItemKeyKeepForever),
                run_limit=rl,
            )
        )
    req = wo.SendTaskBatchInCallerReq(
        database=_encode_db(database, wo.SendTaskBatchInCallerReqDatabaseHorsies, wo.SendTaskBatchInCallerReqDatabaseApp),
        call=wo.SendTaskBatchInCallerReqCall(
            task=wo.SendTaskBatchInCallerReqCallTask(name=task.name),
            trace=None,
            items=wire_items,
        ),
    )
    return wo.encode_send_task_batch_in_caller(req)


def decode_send_batch_in_caller_reply(answered: bool, meta: bytes, values: bytes, task: Task[Any, Any, Any]) -> Any:
    if not answered:
        return decode_refusal(meta)
    ans = wo.decode_send_task_batch_in_caller_answer(meta, values)
    if isinstance(ans, wo.SendTaskBatchInCallerAnsHorsies):
        out = ans.outcome
        if isinstance(out, wo.SendTaskBatchInCallerAnsHorsiesOutcomeWritten):
            items = tuple(
                Sent(
                    task.ref(TaskRunId._from_uuid(it.run)),
                    isinstance(it, wo.SendTaskBatchInCallerAnsHorsiesOutcomeWrittenAnswerItemsItemReplayed),
                )
                for it in out.answer.items
            )
            return Ok(BatchSent(items))
        return Ok(_make_deferred(out.call.text, lambda o: _decode_deferred_task_batch(o, task)))
    return Ok(_make_deferred(ans.call.text, lambda o: _decode_deferred_task_batch(o, task)))


def build_start_in_caller_call(
    database: str | None,
    workflow: Workflow[Any, Any, Any],
    input_val: object,
    *,
    key: Once | None,
    deadline: timedelta | None,
    delay: timedelta | datetime | None,
    priority: int | None,
    retention: Retention | None,
) -> tuple[bytes, bytes] | InvalidCall:
    try:
        plain_input = encode_value(input_val)
        rl = _encode_run_limit(
            workflow._run_limit,
            input_val,
            wo.StartWorkflowInCallerReqCallItemRunLimitWhole,
            wo.StartWorkflowInCallerReqCallItemRunLimitInputField,
            wo.StartWorkflowInCallerReqCallItemRunLimitCreatingRun,
        )
    except (CodecError, ValueError, TypeError) as err:
        return _input_invalid(CallName.START, 'input', err)
    ret = retention if retention is not None else workflow._retention
    req = wo.StartWorkflowInCallerReq(
        database=_encode_db(database, wo.StartWorkflowInCallerReqDatabaseHorsies, wo.StartWorkflowInCallerReqDatabaseApp),
        call=wo.StartWorkflowInCallerReqCall(
            workflow=wo.StartWorkflowInCallerReqCallWorkflow(name=workflow.name, version=workflow.version),
            trace=None,
            item=wo.StartWorkflowInCallerReqCallItem(
                input=plain_input,
                priority=priority,
                retention=_encode_ret(ret, wo.StartWorkflowInCallerReqCallItemRetentionDays, wo.StartWorkflowInCallerReqCallItemRetentionForever),
                due=_encode_due(delay, wo.StartWorkflowInCallerReqCallItemDueNow, wo.StartWorkflowInCallerReqCallItemDueAt, wo.StartWorkflowInCallerReqCallItemDueAfter),
                deadline=_encode_wf_deadline(deadline, wo.StartWorkflowInCallerReqCallItemDeadlineOfVersion, wo.StartWorkflowInCallerReqCallItemDeadlineAt, wo.StartWorkflowInCallerReqCallItemDeadlineAfterDue),
                key=_encode_once(key, wo.StartWorkflowInCallerReqCallItemKey, wo.StartWorkflowInCallerReqCallItemKeyKeepWindow, wo.StartWorkflowInCallerReqCallItemKeyKeepForever),
                run_limit=rl,
            ),
        ),
    )
    return wo.encode_start_workflow_in_caller(req)


def decode_start_in_caller_reply(answered: bool, meta: bytes, values: bytes, workflow: Workflow[Any, Any, Any]) -> Any:
    if not answered:
        return decode_refusal(meta)
    ans = wo.decode_start_workflow_in_caller_answer(meta, values)
    return Ok(_make_deferred(ans.call.text, lambda o: _decode_deferred_wf_start(o, workflow)))


def build_start_batch_in_caller_call(
    database: str | None, workflow: Workflow[Any, Any, Any], items: Sequence[StartItem[Any]]
) -> tuple[bytes, bytes] | InvalidCall:
    wire_items: list[wo.StartWorkflowBatchInCallerReqCallItemsItem] = []
    for it in items:
        try:
            plain_input = encode_value(it._input)
            rl = _encode_run_limit(
                workflow._run_limit,
                it._input,
                wo.StartWorkflowBatchInCallerReqCallItemsItemRunLimitWhole,
                wo.StartWorkflowBatchInCallerReqCallItemsItemRunLimitInputField,
                wo.StartWorkflowBatchInCallerReqCallItemsItemRunLimitCreatingRun,
            )
        except (CodecError, ValueError, TypeError) as err:
            return _input_invalid(CallName.START_BATCH, 'items', err)
        ret = it._retention if it._retention is not None else workflow._retention
        wire_items.append(
            wo.StartWorkflowBatchInCallerReqCallItemsItem(
                input=plain_input,
                priority=it._priority,
                retention=_encode_ret(ret, wo.StartWorkflowBatchInCallerReqCallItemsItemRetentionDays, wo.StartWorkflowBatchInCallerReqCallItemsItemRetentionForever),
                due=_encode_due(it._delay, wo.StartWorkflowBatchInCallerReqCallItemsItemDueNow, wo.StartWorkflowBatchInCallerReqCallItemsItemDueAt, wo.StartWorkflowBatchInCallerReqCallItemsItemDueAfter),
                deadline=_encode_wf_deadline(it._deadline, wo.StartWorkflowBatchInCallerReqCallItemsItemDeadlineOfVersion, wo.StartWorkflowBatchInCallerReqCallItemsItemDeadlineAt, wo.StartWorkflowBatchInCallerReqCallItemsItemDeadlineAfterDue),
                key=_encode_once(it._key, wo.StartWorkflowBatchInCallerReqCallItemsItemKey, wo.StartWorkflowBatchInCallerReqCallItemsItemKeyKeepWindow, wo.StartWorkflowBatchInCallerReqCallItemsItemKeyKeepForever),
                run_limit=rl,
            )
        )
    req = wo.StartWorkflowBatchInCallerReq(
        database=_encode_db(database, wo.StartWorkflowBatchInCallerReqDatabaseHorsies, wo.StartWorkflowBatchInCallerReqDatabaseApp),
        call=wo.StartWorkflowBatchInCallerReqCall(
            workflow=wo.StartWorkflowBatchInCallerReqCallWorkflow(name=workflow.name, version=workflow.version),
            trace=None,
            items=wire_items,
        ),
    )
    return wo.encode_start_workflow_batch_in_caller(req)


def decode_start_batch_in_caller_reply(answered: bool, meta: bytes, values: bytes, workflow: Workflow[Any, Any, Any]) -> Any:
    if not answered:
        return decode_refusal(meta)
    ans = wo.decode_start_workflow_batch_in_caller_answer(meta, values)
    return Ok(_make_deferred(ans.call.text, lambda o: _decode_deferred_wf_batch(o, workflow)))


def build_signal_in_caller_call(
    database: str | None,
    run: WorkflowRunRef[object, object, object],
    payload: Signal[Any],
    *,
    match_key: str | None,
    dedup_key: str | None,
) -> tuple[bytes, bytes] | InvalidCall:
    sig_name = getattr(type(payload), SIGNAL_NAME_ATTR, None)
    if not isinstance(sig_name, str):
        return _input_invalid(CallName.SIGNAL, 'payload', ValueError('signal payload is not decorated with @horsies.signal'))
    try:
        raw_payload = encode_value(payload)
    except (CodecError, ValueError, TypeError) as err:
        return _input_invalid(CallName.SIGNAL, 'payload', err)
    req = wo.SignalWorkflowInCallerReq(
        database=_encode_db(database, wo.SignalWorkflowInCallerReqDatabaseHorsies, wo.SignalWorkflowInCallerReqDatabaseApp),
        call=wo.SignalWorkflowInCallerReqCall(
            run=run.id._uuid,
            workflow=run.workflow_name,
            signal=wo.SignalWorkflowInCallerReqCallSignal(
                name=sig_name, payload=raw_payload, match_key=match_key, dedup_key=dedup_key
            ),
        ),
    )
    return wo.encode_signal_workflow_in_caller(req)


def decode_signal_in_caller_reply(
    answered: bool, meta: bytes, values: bytes, run: WorkflowRunRef[object, object, object], payload: Signal[Any]
) -> Any:
    if not answered:
        return decode_refusal(meta)
    ans = wo.decode_signal_workflow_in_caller_answer(meta, values)
    reply_tp = extract_signal_reply_type(type(payload))
    return Ok(_make_deferred(ans.call.text, lambda o: _decode_deferred_signal(o, run.id, reply_tp)))


def build_signal_or_start_in_caller_call(
    database: str | None,
    workflow: Workflow[Any, Any, Any],
    input_val: object,
    payload: Signal[Any],
    *,
    key: Once,
    match_key: str | None,
    dedup_key: str | None,
) -> tuple[bytes, bytes] | InvalidCall:
    sig_name = getattr(type(payload), SIGNAL_NAME_ATTR, None)
    if not isinstance(sig_name, str):
        return _input_invalid(CallName.SIGNAL_OR_START, 'payload', ValueError('signal payload is not decorated with @horsies.signal'))
    try:
        plain_input = encode_value(input_val)
        raw_payload = encode_value(payload)
        rl = _encode_run_limit(
            workflow._run_limit,
            input_val,
            wo.SignalOrStartWorkflowInCallerReqCallItemRunLimitWhole,
            wo.SignalOrStartWorkflowInCallerReqCallItemRunLimitInputField,
            wo.SignalOrStartWorkflowInCallerReqCallItemRunLimitCreatingRun,
        )
    except (CodecError, ValueError, TypeError) as err:
        return _input_invalid(CallName.SIGNAL_OR_START, 'input', err)
    req = wo.SignalOrStartWorkflowInCallerReq(
        database=_encode_db(database, wo.SignalOrStartWorkflowInCallerReqDatabaseHorsies, wo.SignalOrStartWorkflowInCallerReqDatabaseApp),
        call=wo.SignalOrStartWorkflowInCallerReqCall(
            workflow=wo.SignalOrStartWorkflowInCallerReqCallWorkflow(name=workflow.name, version=workflow.version),
            trace=None,
            item=wo.SignalOrStartWorkflowInCallerReqCallItem(
                input=plain_input,
                priority=None,
                retention=_encode_ret(workflow._retention, wo.SignalOrStartWorkflowInCallerReqCallItemRetentionDays, wo.SignalOrStartWorkflowInCallerReqCallItemRetentionForever),
                due=wo.SignalOrStartWorkflowInCallerReqCallItemDueNow(),
                deadline=wo.SignalOrStartWorkflowInCallerReqCallItemDeadlineOfVersion(),
                key=_encode_once(key, wo.SignalOrStartWorkflowInCallerReqCallItemKey, wo.SignalOrStartWorkflowInCallerReqCallItemKeyKeepWindow, wo.SignalOrStartWorkflowInCallerReqCallItemKeyKeepForever),
                run_limit=rl,
            ),
            signal=wo.SignalOrStartWorkflowInCallerReqCallSignal(
                name=sig_name, payload=raw_payload, match_key=match_key, dedup_key=dedup_key
            ),
        ),
    )
    return wo.encode_signal_or_start_workflow_in_caller(req)


def decode_signal_or_start_in_caller_reply(
    answered: bool, meta: bytes, values: bytes, workflow: Workflow[Any, Any, Any], payload: Signal[Any]
) -> Any:
    if not answered:
        return decode_refusal(meta)
    ans = wo.decode_signal_or_start_workflow_in_caller_answer(meta, values)
    reply_tp = extract_signal_reply_type(type(payload))
    return Ok(_make_deferred(ans.call.text, lambda o: _decode_deferred_sos(o, workflow, reply_tp)))


def build_rerun_in_caller_call(
    database: str | None,
    source: TaskRunRef[Any, Any, Any] | WorkflowRunRef[Any, Any, Any],
    *,
    reason: str,
    key: Once | None,
) -> tuple[bytes, bytes]:
    if isinstance(source, TaskRunRef):
        req = wo.RerunTaskRunInCallerReq(
            database=_encode_db(database, wo.RerunTaskRunInCallerReqDatabaseHorsies, wo.RerunTaskRunInCallerReqDatabaseApp),
            call=wo.RerunTaskRunInCallerReqCall(
                source=source.id._uuid,
                reason=reason,
                key=_encode_once(key, wo.RerunTaskRunInCallerReqCallKey, wo.RerunTaskRunInCallerReqCallKeyKeepWindow, wo.RerunTaskRunInCallerReqCallKeyKeepForever),
                trace=None,
            ),
        )
        return wo.encode_rerun_task_run_in_caller(req)
    wf_req = wo.RerunWorkflowRunInCallerReq(
        database=_encode_db(database, wo.RerunWorkflowRunInCallerReqDatabaseHorsies, wo.RerunWorkflowRunInCallerReqDatabaseApp),
        call=wo.RerunWorkflowRunInCallerReqCall(
            source=source.id._uuid,
            reason=reason,
            key=_encode_once(key, wo.RerunWorkflowRunInCallerReqCallKey, wo.RerunWorkflowRunInCallerReqCallKeyKeepWindow, wo.RerunWorkflowRunInCallerReqCallKeyKeepForever),
            trace=None,
        ),
    )
    return wo.encode_rerun_workflow_run_in_caller(wf_req)


def decode_rerun_in_caller_reply(
    answered: bool, meta: bytes, values: bytes, source: TaskRunRef[Any, Any, Any] | WorkflowRunRef[Any, Any, Any]
) -> Any:
    if not answered:
        return decode_refusal(meta)
    if isinstance(source, TaskRunRef):
        ans = wo.decode_rerun_task_run_in_caller_answer(meta, values)
        if isinstance(ans, wo.RerunTaskRunInCallerAnsHorsies):
            out = ans.outcome
            if isinstance(out, wo.RerunTaskRunInCallerAnsHorsiesOutcomeWritten):
                inner = out.outcome
                replayed = isinstance(inner, wo.RerunTaskRunInCallerAnsHorsiesOutcomeWrittenOutcomeReplayed)
                return Ok(Sent(_ref_for_rerun_task(source, inner.run), replayed))
            return Ok(_make_deferred(out.call.text, lambda o: _decode_deferred_task_rerun(o, source)))
        return Ok(_make_deferred(ans.call.text, lambda o: _decode_deferred_task_rerun(o, source)))
    wf_ans = wo.decode_rerun_workflow_run_in_caller_answer(meta, values)
    if isinstance(wf_ans, wo.RerunWorkflowRunInCallerAnsWritten):
        return Ok(Started(_ref_for_rerun_wf(source, wf_ans.run), False))
    return Ok(_make_deferred(wf_ans.call.text, lambda o: _decode_deferred_wf_rerun(o, source)))


def decode_call_answer_reply(answered: bool, meta: bytes, values: bytes, call: DeferredCall[Any, Any]) -> Any:
    if not answered:
        return decode_refusal(meta)
    ans = wo.decode_call_answer_answer(meta, values)
    match ans:
        case wo.CallAnswerAnsNotCommittedYet():
            return CallNotCommittedYet()
        case wo.CallAnswerAnsNotYetApplied():
            return CallNotYetApplied()
        case wo.CallAnswerAnsNotCommitted():
            return CallNotCommitted()
        case wo.CallAnswerAnsApplied(outcome=out):
            if call._decoder is not None:
                return Ok(call._decoder(out))
            return Ok(make_encoded_value(encode_value(repr(out))))
        case _:
            assert_never(ans)


# --- Repeat decoders


def decode_repeat_task_send(raw: object, task: Task[Any, Any, Any]) -> Sent[TaskRunRef[Any, Any, Any]]:
    rep = cast('wo.RepeatAnsRepairedSendTask', raw)
    item = rep.answer.item
    return Sent(task.ref(TaskRunId._from_uuid(item.run)), isinstance(item, wo.RepeatAnsRepairedSendTaskAnswerItemReplayed))


def decode_repeat_workflow_start(raw: object, workflow: Workflow[Any, Any, Any]) -> Started[WorkflowRunRef[Any, Any, Any]]:
    rep = cast('wo.RepeatAnsRepairedStartWorkflow', raw)
    item = rep.answer.answer.item
    return Started(
        workflow.ref(WorkflowRunId._from_uuid(item.run)),
        isinstance(item, wo.RepeatAnsRepairedStartWorkflowAnswerAnswerItemReplayed),
    )


def _decode_repeat_task_batch(raw: object, task: Task[Any, Any, Any]) -> BatchSent[Sent[TaskRunRef[Any, Any, Any]]]:
    rep = cast('wo.RepeatAnsRepairedSendTaskBatch', raw)
    return BatchSent(
        tuple(
            Sent(
                task.ref(TaskRunId._from_uuid(it.run)),
                isinstance(it, wo.RepeatAnsRepairedSendTaskBatchAnswerItemsItemReplayed),
            )
            for it in rep.answer.items
        )
    )


def _decode_repeat_wf_batch(raw: object, wf: Workflow[Any, Any, Any]) -> BatchSent[Started[WorkflowRunRef[Any, Any, Any]]]:
    rep = cast('wo.RepeatAnsRepairedStartWorkflowBatch', raw)
    return BatchSent(
        tuple(
            Started(
                wf.ref(WorkflowRunId._from_uuid(it.run)),
                isinstance(it, wo.RepeatAnsRepairedStartWorkflowBatchAnswerAnswerItemsItemReplayed),
            )
            for it in rep.answer.answer.items
        )
    )


def _decode_repeat_signal(raw: object, run_id: WorkflowRunId, reply_tp: object) -> SignalSent | SignalAwaitingReply[Any]:
    rep = cast('wo.RepeatAnsRepairedSignalWorkflow', raw)
    return _signal_from_wire_ans(rep.answer, run_id, reply_tp)


def _decode_repeat_sos(raw: object, wf: Workflow[Any, Any, Any], reply_tp: object) -> SignaledOrStarted[Any, Any]:
    rep = cast('wo.RepeatAnsRepairedSignalOrStartWorkflow', raw)
    return _sos_from_wire_ans(rep.answer, wf, reply_tp)


def _decode_repeat_task_rerun(raw: object, src: TaskRunRef[Any, Any, Any]) -> Sent[TaskRunRef[Any, Any, Any]]:
    rep = cast('wo.RepeatAnsRepairedRerunTaskRun', raw)
    inner = rep.answer
    if isinstance(inner, wo.RepeatAnsRepairedRerunTaskRunAnswerEnqueued):
        return Sent(_ref_for_rerun_task(src, inner.run), False)
    if isinstance(inner, wo.RepeatAnsRepairedRerunTaskRunAnswerKeyReplayed):
        return Sent(_ref_for_rerun_task(src, inner.run), True)
    return Sent(_ref_for_rerun_task(src, inner.run), inner.replayed)


def _decode_repeat_wf_rerun(raw: object, src: WorkflowRunRef[Any, Any, Any]) -> Started[WorkflowRunRef[Any, Any, Any]]:
    rep = cast('wo.RepeatAnsRepairedRerunWorkflowRun', raw)
    inner = rep.answer.answer
    if isinstance(inner, wo.RepeatAnsRepairedRerunWorkflowRunAnswerAnswerStarted):
        return Started(_ref_for_rerun_wf(src, inner.run), False)
    if isinstance(inner, wo.RepeatAnsRepairedRerunWorkflowRunAnswerAnswerKeyReplayed):
        return Started(_ref_for_rerun_wf(src, inner.run), True)
    return Started(_ref_for_rerun_wf(src, inner.run), inner.replayed)


def decode_repeat_command_applied(raw: object) -> CommandCommitted | CommandAlreadyInTargetState:
    inner = getattr(raw, 'answer')
    if hasattr(inner, 'applied_at'):
        return CommandCommitted(applied_at=inner.applied_at)
    return CommandAlreadyInTargetState()


def decode_repeat_request_end(raw: object) -> EndRequestRecorded:
    rep = cast('wo.RepeatAnsRepairedRequestWorkflowEnd', raw)
    return EndRequestRecorded(
        window_ends_at=rep.answer.window_ends_at,
        earlier_request_kept=rep.answer.earlier_request_kept,
    )


def decode_repeat_version_move(raw: object) -> VersionMoveRecorded:
    rep = cast('wo.RepeatAnsRepairedMoveWorkflowToVersion', raw)
    return VersionMoveRecorded(version=rep.answer.version)


def decode_repeat_schedule_created(raw: object) -> ScheduleCreated:
    from horsies._app import ScheduleCreated

    rep = cast('wo.RepeatAnsRepairedCreateSchedule', raw)
    return ScheduleCreated(first_fire_at=rep.answer.first_fire_at)


def decode_repeat_fire_schedule(raw: object) -> FiredRun:
    rep = cast('wo.RepeatAnsRepairedFireSchedule', raw)
    a = rep.answer
    run_id: TaskRunId | WorkflowRunId = (
        TaskRunId._from_uuid(a.run.id) if a.run.kind == 'task' else WorkflowRunId._from_uuid(a.run.id)
    )
    return FiredRun(fire_time=a.fire_time, run=run_id, skipped_before=a.skipped_before, already_fired=a.already_fired)


def decode_repeat_set_max_open(raw: object) -> MaxOpenChanged:
    rep = cast('wo.RepeatAnsRepairedSetMaxOpen', raw)
    return MaxOpenChanged(max_open=rep.answer.max_open, holders_above=rep.answer.holders_above)


def decode_repeat_reply(answered: bool, meta: bytes, values: bytes, lost: OutcomeUnknown[Any, Any]) -> Any:
    if not answered:
        return decode_refusal(meta, lost_decoder=lost._decoder)
    ans = wo.decode_repeat_answer(meta, values)
    if lost._decoder is not None:
        return Ok(Repaired(lost._decoder(ans.repaired), ans.first_call_committed))
    encoded = make_encoded_value(encode_value(repr(ans.repaired)))
    return Ok(Repaired(encoded, ans.first_call_committed))


# --- Attempt-scoped wire operations


def build_write_output_call(task_run_uuid: uuid.UUID, retention_class: int, seq: int, chunk: bytes) -> tuple[bytes, bytes]:
    req = wo.WriteOutputReq(
        run=wo.WriteOutputReqRun(id=task_run_uuid, retention_class=retention_class),
        seq=seq,
        chunk=chunk,
    )
    return wo.encode_write_output(req)


def decode_write_output_reply(answered: bool, meta: bytes, values: bytes) -> Any:
    if not answered:
        return decode_refusal(meta)
    wo.decode_write_output_answer(meta, values)
    return Ok(None)


def build_attempt_publish_call(
    task_run_uuid: uuid.UUID, retention_class: int, published: PublishedValue[Any], value: object
) -> tuple[bytes, bytes] | InvalidCall:
    try:
        raw_val = encode_value(value)
    except (CodecError, ValueError, TypeError) as err:
        return _input_invalid(CallName.PUBLISH, 'value', err)
    req = wo.PublishFromAttemptReq(
        run=wo.PublishFromAttemptReqRun(id=task_run_uuid, retention_class=retention_class),
        name=published.name,
        value=raw_val,
    )
    return wo.encode_publish_from_attempt(req)


def decode_attempt_publish_reply(answered: bool, meta: bytes, values: bytes) -> Any:
    if not answered:
        return decode_refusal(meta)
    wo.decode_publish_from_attempt_answer(meta, values)
    return Ok(None)


def build_attempt_read_published_call(
    task_run_uuid: uuid.UUID, retention_class: int, published: PublishedValue[Any]
) -> tuple[bytes, bytes]:
    req = wo.ReadPublishedFromAttemptReq(
        run=wo.ReadPublishedFromAttemptReqRun(id=task_run_uuid, retention_class=retention_class),
        name=published.name,
    )
    return wo.encode_read_published_from_attempt(req)


def decode_attempt_read_published_reply(
    answered: bool, meta: bytes, values: bytes, published: PublishedValue[Any]
) -> Any:
    if not answered:
        return decode_refusal(meta)
    ans = wo.decode_read_published_from_attempt_answer(meta, values)
    if isinstance(ans, wo.ReadPublishedFromAttemptAnsNotPublishedYet):
        return NotPublishedYet()
    return Ok(decode_bytes(ans.value, published._value_type))
