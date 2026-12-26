"""Wire encoders and decoders for send, start, batch, rerun, signal, caller-tx, repeat, and attempt ops."""
# pyright: reportPrivateUsage=false

from __future__ import annotations

import json
import uuid
from collections.abc import Callable, Sequence
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any, Final, Literal, assert_never, cast

from horsies._catalog import wire_ops as wo
from horsies._catalog.wire_common import WireDecodeError, WireDecoder, WireEncoder, decode_answer_envelope
from horsies._outcomes import (
    AttemptPublishedReadOutcome,
    BatchSent,
    BatchStarted,
    Err,
    Found,
    KeyConflict,
    MaybeBatchSent,
    MaybeBatchStarted,
    MaybeRerun,
    MaybeSent,
    MaybeSignaled,
    MaybeSignaledOrStarted,
    MaybeStarted,
    NoRunForKey,
    NotPublishedYet,
    NotRead,
    NotRerun,
    NotSent,
    NotSignaled,
    NotSignaledOrStarted,
    NotStarted,
    Published,
    Rerun,
    Sent,
    Signaled,
    SignaledOpenRun,
    Started,
    StartedWithSignal,
)
from horsies._reasons import BatchItemRefused, CallName, HorsiesDefect, InvalidCall, InvalidCallCode, MaybeReason, ReasonSubject
from horsies._runs import (
    AnyRunRef,
    AnyTaskRunRef,
    AnyWorkflowRunRef,
    DurableRunRef,
    GraphRunRef,
    KeyedRunEnded,
    KeyedRunOpen,
    SignalAwaitingReply,
    SignalDelivery,
    SignalSent,
    TaskRunId,
    TaskRunRef,
    WorkflowRunId,
)
from horsies._class_markers import signal_match_key_rule_of, signal_name_of
from horsies._definitions import DatabaseStepTask, Graph, Retention, RunLimit, Task
from horsies.core.codec import (
    decode_bytes,
    extract_signal_reply_type,
    is_never_type,
    )
from horsies.core.codec_failures import AboveStoredMaximum
from horsies.core.start_by import bounds_first_attempt_only
from horsies.core.text_refusal import key_refusal, text_refusal
from horsies.core.declared_members import encode_as_declared
from horsies.core.end_kind import run_end_kind_of
from horsies.core.outcome_map import (
    value_unreadable,
    RefsOf,
    RunIds,
    WriteVerb,
    failed_write,
    not_read,
)
from horsies.core.refusals import RepairedWrite, WireRefusal, decode_refusal
from horsies.core.run_limit_key import limit_key_field, limit_key_json
from horsies.core.telemetry import active_trace_wire, trace_of

if TYPE_CHECKING:
    from horsies._app import KeyedSendItem, KeyedStartItem, SendItem, StartItem
    from horsies._definitions import (
        StartBy,
        KeyedRunLimit,
        Once,
        PublishedValue,
        Queue,
        RunLimit,
        Signal,
        WorkflowDefinition,
    )


def form_of_ref(run: AnyWorkflowRunRef) -> Literal['GRAPH', 'DURABLE_FUNCTION']:
    """The form that a workflow run ref names. The core refuses a read, a wait or a signal of a run of the
    other form (`RunOfAnotherDefinition`), also for a ref made from an id alone."""
    match run:
        case GraphRunRef():
            return 'GRAPH'
        case DurableRunRef():
            return 'DURABLE_FUNCTION'


def _encode_ret[D, F](retention: Retention, days_cls: Callable[..., D], forever_cls: type[F]) -> D | F:
    if retention._days is None:
        return forever_cls()
    return days_cls(days=retention._days)


def _encode_opt_ret[D, F](retention: Retention | None, days_cls: Callable[..., D], forever_cls: type[F]) -> D | F | None:
    if retention is None:
        return None
    return _encode_ret(retention, days_cls, forever_cls)


def _encode_due[N, A, D](
    delay: timedelta | datetime | None, now_cls: type[N], at_cls: Callable[..., A], after_cls: Callable[..., D]
) -> N | A | D:
    if delay is None:
        return now_cls()
    if isinstance(delay, timedelta):
        return after_cls(delay=delay)
    return at_cls(at=delay)


def _encode_task_deadline[A, D](
    start_by: StartBy | None, at_cls: Callable[..., A], after_cls: Callable[..., D]
) -> A | D | None:
    if start_by is None:
        return None
    scope: Literal['first_attempt', 'every_attempt'] = (
        'first_attempt' if bounds_first_attempt_only(start_by) else 'every_attempt'
    )
    if isinstance(start_by._time, timedelta):
        return after_cls(after=start_by._time, scope=scope)
    return at_cls(at=start_by._time, scope=scope)


def _encode_wf_deadline[O, A, D](
    deadline: timedelta | datetime | None, of_ver_cls: type[O], at_cls: Callable[..., A], after_cls: Callable[..., D]
) -> O | A | D:
    if deadline is None:
        return of_ver_cls()
    if isinstance(deadline, timedelta):
        return after_cls(after=deadline)
    return at_cls(at=deadline)


def _encode_once[K, W, F](
    key: Once | None, key_cls: Callable[..., K], win_cls: Callable[..., W], forever_cls: type[F]
) -> K | None:
    if key is None:
        return None
    keep: W | F = forever_cls() if key._keep is None else win_cls(keep=key._keep)
    return key_cls(key=key._key, keep=keep)


# SAFETY: `input_val` is the caller's input of any type; it goes unchanged to `limit_key_json`, which reads the key field of the limit from it.
def encode_run_limit[W, I, C](
    run_limit: RunLimit | KeyedRunLimit | None,
    input_val: object,
    whole_cls: Callable[..., W],
    field_cls: Callable[..., I],
    creating_cls: Callable[..., C],
    call: CallName,
    field: str,
) -> W | I | C | None | InvalidCall:
    """The wire form of a run limit, or the `InvalidCall` when the limit key of the input cannot be encoded. A send, a
    recorded send and a recorded start each name their limit in this form; the core makes the key."""
    if run_limit is None:
        return None
    if isinstance(run_limit, RunLimit):
        return whole_cls(limit=run_limit._name)
    match run_limit._scope:
        case 'CREATING_RUN':
            return creating_cls(limit=run_limit._limit._name)
        case 'INPUT_FIELD':
            encoded_key = limit_key_json(run_limit, input_val, call.value)
            if isinstance(encoded_key, Err):
                return _input_invalid(call, field, encoded_key.error.message)
            return field_cls(
                limit=run_limit._limit._name,
                field=limit_key_field(run_limit, call.value),
                value=encoded_key.value,
            )
        case other:
            raise HorsiesDefect(call.value, f'a keyed run limit has the scope {other!r}, which the wire does not name')


def _input_invalid(
    call: CallName, field: str, detail: str, code: InvalidCallCode = InvalidCallCode.INPUT_REFUSED
) -> InvalidCall:
    return InvalidCall(
        code=code,
        field=field,
        subject=ReasonSubject(call=call, target=None),
        detail=detail,
    )


def zone_missing_refusal(call: CallName, field: str, instant: timedelta | datetime | None) -> InvalidCall | None:
    """`TIME_ZONE_MISSING` for a datetime without a time zone, else `None`.

    The wire encoder trusts this check: it treats a datetime without a time zone as a defect.
    """
    if isinstance(instant, datetime) and (instant.tzinfo is None or instant.utcoffset() is None):
        return InvalidCall(
            code=InvalidCallCode.TIME_ZONE_MISSING,
            field=field,
            subject=ReasonSubject(call=call, target=None),
            detail=f'{field} is a datetime without a time zone',
        )
    return None


_WIRE_MICROSECONDS_MINIMUM: Final[int] = -(2**63)
_WIRE_MICROSECONDS_MAXIMUM: Final[int] = 2**63 - 1
"""A duration is a signed 64-bit count of microseconds on the wire."""


# SAFETY: `value` is what the caller gave, of any type for an untyped caller; a value that is no duration has nothing to check.
def _duration_out_of_range(call: CallName, field: str, value: object) -> InvalidCall | None:
    """`DURATION_OUT_OF_RANGE` for a duration that does not fit the wire count
    of microseconds, else `None`. The wire encoder trusts this check."""
    if not isinstance(value, timedelta):
        return None
    microseconds = (value.days * 86_400 + value.seconds) * 1_000_000 + value.microseconds
    if _WIRE_MICROSECONDS_MINIMUM <= microseconds <= _WIRE_MICROSECONDS_MAXIMUM:
        return None
    return InvalidCall(
        code=InvalidCallCode.DURATION_OUT_OF_RANGE,
        field=field,
        subject=ReasonSubject(call=call, target=None),
        detail=f'{field} is {value}; it does not fit a signed 64-bit count of microseconds',
    )


def _times_refused(
    call: CallName, delay: timedelta | datetime | None, bound_field: str, bound: timedelta | datetime | None
) -> InvalidCall | None:
    """The first refusal of the two times of a send or a start: a datetime without a time zone, or a duration that
    does not fit the wire. `bound_field` is the option that gave `bound`."""
    return (
        zone_missing_refusal(call, 'delay', delay)
        or zone_missing_refusal(call, bound_field, bound)
        or _duration_out_of_range(call, 'delay', delay)
        or _duration_out_of_range(call, bound_field, bound)
    )


def send_times_refused(
    call: CallName, delay: timedelta | datetime | None, start_by: StartBy | None
) -> InvalidCall | None:
    """The first refusal of the two times of a task call, `delay` and `start_by`, else `None`. Pure."""
    return _times_refused(call, delay, 'start_by', None if start_by is None else start_by._time)


def start_times_refused(
    call: CallName, delay: timedelta | datetime | None, deadline: timedelta | datetime | None
) -> InvalidCall | None:
    """The first refusal of the two times of a workflow call, `delay` and `deadline`, else `None`. Pure."""
    return _times_refused(call, delay, 'deadline', deadline)


# SAFETY: `value` is a user value of any type; `encode_as_declared` returns an `Err` for a value that cannot cross the wire or does not fit `declared`, and the function turns it into an `InvalidCall`.
def _encoded(
    value: object,
    call: CallName,
    field: str,
    code: InvalidCallCode = InvalidCallCode.INPUT_REFUSED,
    *,
    declared: object = object,
) -> bytes | InvalidCall:
    """The wire bytes of `value`, or the `InvalidCall` that names why the value cannot cross the wire: `VALUE_TOO_LARGE` for
    a value above the stored maximum, as the core gives it, and `code` for every other cause.

    `declared` is the type that the definition declares for the value (`encode_as_declared` checks the fit)."""
    encoded = encode_as_declared(value, declared)
    if isinstance(encoded, Err):
        refused = InvalidCallCode.VALUE_TOO_LARGE if isinstance(encoded.error, AboveStoredMaximum) else code
        return _input_invalid(call, field, encoded.error.message, refused)
    return encoded.value


def _refused_item(item: int, cause: InvalidCall) -> BatchItemRefused:
    """The reason of a batch that wrote nothing because the client refuses its item `item` (from 0) for the check `cause`.
    The core gives the same reason for an item that fails a check of the core."""
    return BatchItemRefused(item=item, cause=cause, subject=cause.subject, detail=f'item {item}: {cause.detail}')


def build_refused_in_caller_call(call: CallName) -> tuple[bytes, bytes]:
    """The call that tells the core that the client refused `call` itself, so that the caller transaction (or the
    transaction of a database step) can only roll back, as after a refusal of the core. Its answer is empty."""
    return json.dumps({'refused_by_client': call.value}).encode(), b''


def _form_of[G, D](workflow: WorkflowDefinition, graph_form: type[G], durable_form: type[D]) -> G | D:
    """The form of the workflow on a request: the core needs it to name the definition of the runs it makes."""
    return graph_form() if isinstance(workflow, Graph) else durable_form()


def _task_refs(task: Task[Any, Any, Any]) -> RefsOf:
    def refs(ids: RunIds) -> tuple[AnyTaskRunRef, ...]:
        return tuple(task.ref(i) for i in ids if isinstance(i, TaskRunId))

    return refs


def _workflow_refs(workflow: WorkflowDefinition) -> RefsOf:
    def refs(ids: RunIds) -> tuple[AnyWorkflowRunRef, ...]:
        return tuple(workflow.ref(i) for i in ids if isinstance(i, WorkflowRunId))

    return refs


def _as_task_run(run: TaskRunId | WorkflowRunId) -> TaskRunId:
    if isinstance(run, TaskRunId):
        return run
    raise HorsiesDefect('wire.refusal', 'a key conflict of a task call named a workflow run')


def _as_workflow_run(run: TaskRunId | WorkflowRunId) -> WorkflowRunId:
    if isinstance(run, WorkflowRunId):
        return run
    raise HorsiesDefect('wire.refusal', 'a key conflict of a workflow call named a task run')


type SentTask = Task[Any, Any, Any] | DatabaseStepTask[Any, Any, Any]
"""What a send call can hold as its task. The public signature takes `Task` only; a caller that gets past the type check
with a `DatabaseStepTask` is answered by the core, which refuses a task that is not a queued task."""


def _run_limit_to_send(task: SentTask) -> RunLimit | KeyedRunLimit | None:
    """The run limit that a send names for `task`. A database step task has none: the core refuses its send before any
    limit is read."""
    match task:
        case Task():
            return task._run_limit
        case DatabaseStepTask():
            return None
        case _:
            assert_never(task)


def _core_fact_missing(call: str, what: str) -> HorsiesDefect:
    """A defect for a fact that the v10 answer needs and the core does not give yet."""
    return HorsiesDefect(call, f'core fact missing: {what}')


type _SignalDeliveryAnswer = (
    wo.SignalOrStartWorkflowAnsStartedWithSignalDelivery
    | wo.SignalOrStartWorkflowAnsStartedByEarlierCopyDelivery
    | wo.CallAnswerAnsAppliedOutcomeRunStartedWithSignalDelivery
    | wo.RepeatAnsRepairedSignalOrStartWorkflowAnswerStartedWithSignalDelivery
    | wo.RepeatAnsRepairedSignalOrStartWorkflowAnswerStartedByEarlierCopyDelivery
    | wo.SignalWorkflowAnsAcceptedDelivery
    | wo.SignalWorkflowAnsAlreadyAppliedDelivery
    | wo.SignalOrStartWorkflowAnsSignaledOpenRunSignalAcceptedDelivery
    | wo.SignalOrStartWorkflowAnsSignaledOpenRunSignalAlreadyAppliedDelivery
    | wo.CallAnswerAnsAppliedOutcomeSignalSentAnswerAcceptedDelivery
    | wo.CallAnswerAnsAppliedOutcomeSignalSentAnswerAlreadyAppliedDelivery
    | wo.CallAnswerAnsAppliedOutcomeSignaledOpenRunAnswerAcceptedDelivery
    | wo.CallAnswerAnsAppliedOutcomeSignaledOpenRunAnswerAlreadyAppliedDelivery
    | wo.RepeatAnsRepairedSignalWorkflowAnswerAcceptedDelivery
    | wo.RepeatAnsRepairedSignalWorkflowAnswerAlreadyAppliedDelivery
    | wo.RepeatAnsRepairedSignalOrStartWorkflowAnswerSignaledOpenRunSignalAcceptedDelivery
    | wo.RepeatAnsRepairedSignalOrStartWorkflowAnswerSignaledOpenRunSignalAlreadyAppliedDelivery
)
"""Where a signal went that the run took, in each answer of the core that carries it."""


def _signal_delivery_from_wire(delivery: _SignalDeliveryAnswer) -> SignalDelivery:
    """An open wait took the signal, or it waits in the buffer of the run. Pure."""
    match delivery:
        case wo.SignalOrStartWorkflowAnsStartedWithSignalDeliveryDelivered():
            return SignalDelivery.DELIVERED
        case wo.SignalOrStartWorkflowAnsStartedWithSignalDeliveryBuffered():
            return SignalDelivery.BUFFERED
        case _:
            assert_never(delivery)


def buffered_count_of(delivery: SignalDelivery, waiting_in_buffer: int | None) -> int | None:
    """The buffered count that a signal answer names. The core counts the signals of the name that wait in the buffer
    for each accepted signal; the answer has the count only when the signal itself is buffered."""
    match delivery:
        case SignalDelivery.BUFFERED:
            return waiting_in_buffer
        case SignalDelivery.DELIVERED | SignalDelivery.DUPLICATE:
            return None


# SAFETY: `reply_tp` is the typing form of the reply type of a signal (any form); `is_never_type` is the only check that reads it, and `SignalAwaitingReply` stores it unread.
def _build_signal_obj(
    run_id: WorkflowRunId,
    delivery: SignalDelivery,
    waiting_in_buffer: int | None,
    signal_seq: int,
    reply_tp: object,
    retention_class_id: int,
    dedup_digest: uuid.UUID,
) -> SignalSent | SignalAwaitingReply[Any]:
    buffered = buffered_count_of(delivery, waiting_in_buffer)
    if not is_never_type(reply_tp):
        return SignalAwaitingReply[Any](run_id, delivery, buffered, signal_seq, reply_tp, retention_class_id, dedup_digest)
    return SignalSent(run_id, delivery, buffered, signal_seq, retention_class_id, dedup_digest)


# --- Send / Start / Batch / Rerun / Signal / Key lookups


def send_replayed(
    item: wo.SendTaskAnsItem
    | wo.SendTaskBatchAnsItemsItem
    | wo.RepeatAnsRepairedSendTaskAnswerItem
    | wo.RepeatAnsRepairedSendTaskBatchAnswerItemsItem,
) -> bool:
    """Whether the key of a send named the run of an earlier, equal send (`already_sent`). Pure."""
    match item:
        case (
            wo.SendTaskAnsItemSent()
            | wo.SendTaskBatchAnsItemsItemSent()
        ):
            return False
        case (
            wo.SendTaskAnsItemReplayed()
            | wo.SendTaskBatchAnsItemsItemReplayed()
        ):
            return True
        case _:
            assert_never(item)


def start_replayed(
    item: wo.StartWorkflowAnsAnswerItem
    | wo.StartWorkflowBatchAnsAnswerItemsItem
    | wo.RepeatAnsRepairedStartWorkflowAnswerAnswerItem
    | wo.RepeatAnsRepairedStartWorkflowBatchAnswerAnswerItemsItem,
) -> bool:
    """Whether the key of a start named the run of an earlier, equal start (`already_started`). Pure."""
    match item:
        case (
            wo.StartWorkflowAnsAnswerItemStarted()
            | wo.StartWorkflowBatchAnsAnswerItemsItemStarted()
        ):
            return False
        case (
            wo.StartWorkflowAnsAnswerItemReplayed()
            | wo.StartWorkflowBatchAnsAnswerItemsItemReplayed()
        ):
            return True
        case _:
            assert_never(item)


_DUE_NOW_WIRE: Final[dict[str, object]] = {'kind': 'now'}
_RET_FOREVER_WIRE: Final[dict[str, object]] = {'kind': 'forever'}
_KEY_KEEP_FOREVER_WIRE: Final[dict[str, object]] = {'kind': 'forever'}
_WF_DEADLINE_OF_VERSION_WIRE: Final[dict[str, object]] = {'kind': 'of_version'}
_WF_FORM_GRAPH_WIRE: Final[dict[str, object]] = {'kind': 'graph'}
_WF_FORM_DURABLE_WIRE: Final[dict[str, object]] = {'kind': 'durable_function'}


def _enc_trace_wire(enc: WireEncoder) -> dict[str, object] | None:
    active = active_trace_wire()
    if active is None:
        return None
    trace_id, carrier = active
    return {'trace_id': str(trace_id), 'carrier': enc.slot(carrier)}


def _enc_opt_ret_wire(retention: Retention | None) -> dict[str, object] | None:
    if retention is None:
        return None
    if retention._days is None:
        return _RET_FOREVER_WIRE
    return {'kind': 'days', 'days': retention._days}


def _enc_due_wire(delay: timedelta | datetime | None, enc: WireEncoder) -> dict[str, object]:
    if delay is None:
        return _DUE_NOW_WIRE
    if isinstance(delay, timedelta):
        return {'kind': 'after', 'delay': enc.micros(delay)}
    return {'kind': 'at', 'at': enc.epoch_micros(delay)}


def _enc_task_deadline_wire(start_by: StartBy | None, enc: WireEncoder) -> dict[str, object] | None:
    if start_by is None:
        return None
    scope: Literal['first_attempt', 'every_attempt'] = (
        'first_attempt' if bounds_first_attempt_only(start_by) else 'every_attempt'
    )
    if isinstance(start_by._time, timedelta):
        return {'kind': 'after_due', 'after': enc.micros(start_by._time), 'scope': scope}
    return {'kind': 'at', 'at': enc.epoch_micros(start_by._time), 'scope': scope}


def _enc_wf_deadline_wire(deadline: timedelta | datetime | None, enc: WireEncoder) -> dict[str, object]:
    if deadline is None:
        return _WF_DEADLINE_OF_VERSION_WIRE
    if isinstance(deadline, timedelta):
        return {'kind': 'after_due', 'after': enc.micros(deadline)}
    return {'kind': 'at', 'at': enc.epoch_micros(deadline)}


def _enc_once_wire(key: Once | None, enc: WireEncoder) -> dict[str, object] | None:
    if key is None:
        return None
    keep: dict[str, object] = _KEY_KEEP_FOREVER_WIRE if key._keep is None else {'kind': 'window', 'keep': enc.micros(key._keep)}
    return {'key': key._key, 'keep': keep}


# SAFETY: `input_val` is the caller's input of any type; it goes unchanged to `limit_key_json`.
def _enc_run_limit_wire(
    run_limit: RunLimit | KeyedRunLimit | None,
    input_val: object,
    enc: WireEncoder,
    call: CallName,
    field: str,
) -> dict[str, object] | None | InvalidCall:
    if run_limit is None:
        return None
    if isinstance(run_limit, RunLimit):
        return {'kind': 'whole', 'limit': run_limit._name}
    match run_limit._scope:
        case 'CREATING_RUN':
            return {'kind': 'creating_run', 'limit': run_limit._limit._name}
        case 'INPUT_FIELD':
            encoded_key = limit_key_json(run_limit, input_val, call.value)
            if isinstance(encoded_key, Err):
                return _input_invalid(call, field, encoded_key.error.message)
            return {
                'kind': 'input_field',
                'limit': run_limit._limit._name,
                'field': limit_key_field(run_limit, call.value),
                'value': enc.slot(encoded_key.value),
            }
        case other:
            raise HorsiesDefect(call.value, f'a keyed run limit has the scope {other!r}, which the wire does not name')


def _decode_sent_item_wire(raw: object, dec: WireDecoder, task: Task[Any, Any, Any]) -> Sent:
    obj = dec.expect_dict(raw, 'SendTaskAnsItem')
    tag = dec.expect_str(obj.get('kind'), 'SendTaskAnsItem.kind')
    if tag == 'sent':
        replayed = False
    elif tag == 'replayed':
        replayed = True
    else:
        raise WireDecodeError(dec.in_answer(f'unknown tag {tag!r} for SendTaskAnsItem'))
    if 'run' not in obj:
        raise WireDecodeError(dec.in_answer('missing member SendTaskAnsItem.run'))
    run_uuid = dec.expect_uuid(obj['run'], 'SendTaskAnsItem.run')
    return Sent(task.ref(TaskRunId._from_uuid(run_uuid)), replayed)


def _decode_started_item_wire(raw: object, dec: WireDecoder, workflow: WorkflowDefinition) -> Started:
    obj = dec.expect_dict(raw, 'StartWorkflowAnsAnswerItem')
    tag = dec.expect_str(obj.get('kind'), 'StartWorkflowAnsAnswerItem.kind')
    if tag == 'started':
        replayed = False
    elif tag == 'replayed':
        replayed = True
    else:
        raise WireDecodeError(dec.in_answer(f'unknown tag {tag!r} for StartWorkflowAnsAnswerItem'))
    if 'run' not in obj:
        raise WireDecodeError(dec.in_answer('missing member StartWorkflowAnsAnswerItem.run'))
    run_uuid = dec.expect_uuid(obj['run'], 'StartWorkflowAnsAnswerItem.run')
    return Started(workflow.ref(WorkflowRunId._from_uuid(run_uuid)), replayed)


# SAFETY: `input_val` is the caller's input of any type; `_encoded` refuses a value that cannot cross the wire before the call is built.
def build_send_task_call(
    task: SentTask,
    input_val: object,
    *,
    key: Once | None,
    start_by: StartBy | None,
    delay: timedelta | datetime | None,
    priority: int | None,
    retention: Retention | None,
    queue: Queue | None,
) -> tuple[bytes, bytes] | InvalidCall:
    plain_input = _encoded(input_val, CallName.SEND, 'input', declared=task._input_type)
    if isinstance(plain_input, InvalidCall):
        return plain_input
    zone_refusal = send_times_refused(CallName.SEND, delay, start_by)
    if zone_refusal is not None:
        return zone_refusal
    refused_key = key_refusal(CallName.SEND, 'key', key)
    if refused_key is not None:
        return refused_key
    enc = WireEncoder()
    args: dict[str, object] = {'task': {'name': task.name}}
    trace_obj = _enc_trace_wire(enc)
    if trace_obj is not None:
        args['trace'] = trace_obj
    item: dict[str, object] = {'input': enc.slot(plain_input)}
    if priority is not None:
        item['priority'] = priority
    if queue is not None:
        item['queue'] = queue.name
    ret_obj = _enc_opt_ret_wire(retention)
    if ret_obj is not None:
        item['retention'] = ret_obj
    item['due'] = _enc_due_wire(delay, enc)
    dl_obj = _enc_task_deadline_wire(start_by, enc)
    if dl_obj is not None:
        item['deadline'] = dl_obj
    key_obj = _enc_once_wire(key, enc)
    if key_obj is not None:
        item['key'] = key_obj
    rl = _enc_run_limit_wire(_run_limit_to_send(task), input_val, enc, CallName.SEND, 'input')
    if isinstance(rl, InvalidCall):
        return rl
    if rl is not None:
        item['run_limit'] = rl
    args['item'] = item
    return enc.finish({'op': 'send_task', 'args': args})


def decode_send_task_reply(
    answered: bool, meta: bytes, values: bytes, task: Task[Any, Any, Any]
) -> Sent | NotSent | MaybeSent | KeyConflict[AnyTaskRunRef]:
    if not answered:
        # SAFETY: the call's own decoder gives the narrow reason union of this call.
        return cast('Sent | NotSent | MaybeSent | KeyConflict[AnyTaskRunRef]', failed_write(
            decode_refusal(meta, lost_decoder=lambda raw: decode_repeat_task_send(raw, task)),
            WriteVerb.SEND,
            refs_of=_task_refs(task),
            conflict_ref_of=lambda run: task.ref(_as_task_run(run)),
            decoder=lambda r: r,
        ))

    raw_answer = decode_answer_envelope(meta)
    dec = WireDecoder(values, 'send_task.answer')
    obj = dec.expect_dict(raw_answer, 'SendTaskAns')
    if 'item' not in obj:
        raise WireDecodeError(dec.in_answer('missing member SendTaskAns.item'))
    return _decode_sent_item_wire(obj['item'], dec, task)


def _run_limit_depends_on_input(run_limit: RunLimit | KeyedRunLimit | None) -> bool:
    return run_limit is not None and not isinstance(run_limit, RunLimit) and run_limit._scope == 'INPUT_FIELD'


def build_send_batch_call(task: SentTask, items: Sequence[SendItem[Any] | KeyedSendItem[Any]]) -> tuple[bytes, bytes] | BatchItemRefused:
    run_limit = _run_limit_to_send(task)
    per_item_limit = _run_limit_depends_on_input(run_limit)
    enc = WireEncoder()
    args: dict[str, object] = {'task': {'name': task.name}}
    trace_obj = _enc_trace_wire(enc)
    if trace_obj is not None:
        args['trace'] = trace_obj
    static_rl = None if per_item_limit else _enc_run_limit_wire(run_limit, None, enc, CallName.SEND_BATCH, 'input')
    if isinstance(static_rl, InvalidCall):
        return _refused_item(0, static_rl)
    wire_items: list[dict[str, object]] = []
    for index, it in enumerate(items):
        plain_input = _encoded(it._input, CallName.SEND_BATCH, 'input', declared=task._input_type)
        if isinstance(plain_input, InvalidCall):
            return _refused_item(index, plain_input)
        zone_refusal = send_times_refused(CallName.SEND_BATCH, it._delay, it._start_by)
        if zone_refusal is not None:
            return _refused_item(index, zone_refusal)
        refused_key = key_refusal(CallName.SEND_BATCH, 'key', getattr(it, '_key', None))
        if refused_key is not None:
            return _refused_item(index, refused_key)
        item_obj: dict[str, object] = {'input': enc.slot(plain_input)}
        if it._priority is not None:
            item_obj['priority'] = it._priority
        if it._queue is not None:
            item_obj['queue'] = it._queue.name
        ret_obj = _enc_opt_ret_wire(it._retention)
        if ret_obj is not None:
            item_obj['retention'] = ret_obj
        item_obj['due'] = _enc_due_wire(it._delay, enc)
        dl_obj = _enc_task_deadline_wire(it._start_by, enc)
        if dl_obj is not None:
            item_obj['deadline'] = dl_obj
        key_obj = _enc_once_wire(it._key, enc)
        if key_obj is not None:
            item_obj['key'] = key_obj
        rl = _enc_run_limit_wire(run_limit, it._input, enc, CallName.SEND_BATCH, 'input') if per_item_limit else static_rl
        if isinstance(rl, InvalidCall):
            return _refused_item(index, rl)
        if rl is not None:
            item_obj['run_limit'] = rl
        wire_items.append(item_obj)
    args['items'] = wire_items
    return enc.finish({'op': 'send_task_batch', 'args': args})


def decode_send_batch_reply(
    answered: bool, meta: bytes, values: bytes, task: Task[Any, Any, Any]
) -> BatchSent | NotSent | MaybeBatchSent:
    if not answered:
        # SAFETY: the call's own decoder gives the narrow reason union of this call.
        return cast('BatchSent | NotSent | MaybeBatchSent', failed_write(
            decode_refusal(meta, lost_decoder=lambda raw: decode_repeat_task_batch(raw, task)),
            WriteVerb.SEND_BATCH,
            refs_of=_task_refs(task),
            decoder=lambda r: r,
        ))

    raw_answer = decode_answer_envelope(meta)
    dec = WireDecoder(values, 'send_task_batch.answer')
    obj = dec.expect_dict(raw_answer, 'SendTaskBatchAns')
    if 'items' not in obj:
        raise WireDecodeError(dec.in_answer('missing member SendTaskBatchAns.items'))
    raw_items = dec.expect_list(obj['items'], 'SendTaskBatchAns.items')
    return BatchSent(tuple(_decode_sent_item_wire(it, dec, task) for it in raw_items))


# SAFETY: `input_val` is the caller's input of any type; `_encoded` refuses a value that cannot cross the wire before the call is built.
def build_start_workflow_call(
    workflow: WorkflowDefinition,
    input_val: object,
    *,
    key: Once | None,
    deadline: timedelta | None,
    delay: timedelta | datetime | None,
    priority: int | None,
    retention: Retention | None,
) -> tuple[bytes, bytes] | InvalidCall:
    plain_input = _encoded(input_val, CallName.START, 'input', declared=workflow._input_type)
    if isinstance(plain_input, InvalidCall):
        return plain_input
    zone_refusal = start_times_refused(CallName.START, delay, deadline)
    if zone_refusal is not None:
        return zone_refusal
    refused_key = key_refusal(CallName.START, 'key', key)
    if refused_key is not None:
        return refused_key
    enc = WireEncoder()
    wf_form = _WF_FORM_GRAPH_WIRE if isinstance(workflow, Graph) else _WF_FORM_DURABLE_WIRE
    args: dict[str, object] = {'workflow': {'name': workflow.name, 'version': workflow.version, 'form': wf_form}}
    trace_obj = _enc_trace_wire(enc)
    if trace_obj is not None:
        args['trace'] = trace_obj
    item: dict[str, object] = {'input': enc.slot(plain_input)}
    if priority is not None:
        item['priority'] = priority
    ret_obj = _enc_opt_ret_wire(retention)
    if ret_obj is not None:
        item['retention'] = ret_obj
    item['due'] = _enc_due_wire(delay, enc)
    item['deadline'] = _enc_wf_deadline_wire(deadline, enc)
    key_obj = _enc_once_wire(key, enc)
    if key_obj is not None:
        item['key'] = key_obj
    rl = _enc_run_limit_wire(workflow._run_limit, input_val, enc, CallName.START, 'input')
    if isinstance(rl, InvalidCall):
        return rl
    if rl is not None:
        item['run_limit'] = rl
    args['item'] = item
    return enc.finish({'op': 'start_workflow', 'args': args})


def decode_start_workflow_reply(
    answered: bool, meta: bytes, values: bytes, workflow: WorkflowDefinition
) -> Started | NotStarted | MaybeStarted | KeyConflict[AnyWorkflowRunRef]:
    if not answered:
        # SAFETY: the call's own decoder gives the narrow reason union of this call.
        return cast('Started | NotStarted | MaybeStarted | KeyConflict[AnyWorkflowRunRef]', failed_write(
            decode_refusal(meta, lost_decoder=lambda raw: decode_repeat_workflow_start(raw, workflow)),
            WriteVerb.START,
            refs_of=_workflow_refs(workflow),
            conflict_ref_of=lambda run: workflow.ref(_as_workflow_run(run)),
            decoder=lambda r: r,
        ))

    raw_answer = decode_answer_envelope(meta)
    dec = WireDecoder(values, 'start_workflow.answer')
    obj = dec.expect_dict(raw_answer, 'StartWorkflowAns')
    if 'answer' not in obj:
        raise WireDecodeError(dec.in_answer('missing member StartWorkflowAns.answer'))
    ans_obj = dec.expect_dict(obj['answer'], 'StartWorkflowAnsAnswer')
    if 'item' not in ans_obj:
        raise WireDecodeError(dec.in_answer('missing member StartWorkflowAnsAnswer.item'))
    return _decode_started_item_wire(ans_obj['item'], dec, workflow)


def build_start_batch_call(workflow: WorkflowDefinition, items: Sequence[StartItem[Any] | KeyedStartItem[Any]]) -> tuple[bytes, bytes] | BatchItemRefused:
    run_limit = workflow._run_limit
    per_item_limit = _run_limit_depends_on_input(run_limit)
    enc = WireEncoder()
    wf_form = _WF_FORM_GRAPH_WIRE if isinstance(workflow, Graph) else _WF_FORM_DURABLE_WIRE
    args: dict[str, object] = {'workflow': {'name': workflow.name, 'version': workflow.version, 'form': wf_form}}
    trace_obj = _enc_trace_wire(enc)
    if trace_obj is not None:
        args['trace'] = trace_obj
    static_rl = None if per_item_limit else _enc_run_limit_wire(run_limit, None, enc, CallName.START_BATCH, 'input')
    if isinstance(static_rl, InvalidCall):
        return _refused_item(0, static_rl)
    wire_items: list[dict[str, object]] = []
    for index, it in enumerate(items):
        plain_input = _encoded(it._input, CallName.START_BATCH, 'input', declared=workflow._input_type)
        if isinstance(plain_input, InvalidCall):
            return _refused_item(index, plain_input)
        zone_refusal = start_times_refused(CallName.START_BATCH, it._delay, it._deadline)
        if zone_refusal is not None:
            return _refused_item(index, zone_refusal)
        refused_key = key_refusal(CallName.START_BATCH, 'key', getattr(it, '_key', None))
        if refused_key is not None:
            return _refused_item(index, refused_key)
        item_obj: dict[str, object] = {'input': enc.slot(plain_input)}
        if it._priority is not None:
            item_obj['priority'] = it._priority
        ret_obj = _enc_opt_ret_wire(it._retention)
        if ret_obj is not None:
            item_obj['retention'] = ret_obj
        item_obj['due'] = _enc_due_wire(it._delay, enc)
        item_obj['deadline'] = _enc_wf_deadline_wire(it._deadline, enc)
        key_obj = _enc_once_wire(it._key, enc)
        if key_obj is not None:
            item_obj['key'] = key_obj
        rl = _enc_run_limit_wire(run_limit, it._input, enc, CallName.START_BATCH, 'input') if per_item_limit else static_rl
        if isinstance(rl, InvalidCall):
            return _refused_item(index, rl)
        if rl is not None:
            item_obj['run_limit'] = rl
        wire_items.append(item_obj)
    args['items'] = wire_items
    return enc.finish({'op': 'start_workflow_batch', 'args': args})


def decode_start_batch_reply(
    answered: bool, meta: bytes, values: bytes, workflow: WorkflowDefinition
) -> BatchStarted | NotStarted | MaybeBatchStarted:
    if not answered:
        # SAFETY: the call's own decoder gives the narrow reason union of this call.
        return cast('BatchStarted | NotStarted | MaybeBatchStarted', failed_write(
            decode_refusal(meta, lost_decoder=lambda raw: decode_repeat_wf_batch(raw, workflow)),
            WriteVerb.START_BATCH,
            refs_of=_workflow_refs(workflow),
            decoder=lambda r: r,
        ))

    raw_answer = decode_answer_envelope(meta)
    dec = WireDecoder(values, 'start_workflow_batch.answer')
    obj = dec.expect_dict(raw_answer, 'StartWorkflowBatchAns')
    if 'answer' not in obj:
        raise WireDecodeError(dec.in_answer('missing member StartWorkflowBatchAns.answer'))
    ans_obj = dec.expect_dict(obj['answer'], 'StartWorkflowBatchAnsAnswer')
    if 'items' not in ans_obj:
        raise WireDecodeError(dec.in_answer('missing member StartWorkflowBatchAnsAnswer.items'))
    raw_items = dec.expect_list(ans_obj['items'], 'StartWorkflowBatchAnsAnswer.items')
    return BatchStarted(tuple(_decode_started_item_wire(it, dec, workflow) for it in raw_items))


def build_signal_call(
    run: AnyWorkflowRunRef,
    payload: Signal[Any],
    *,
    match_key: str | None,
    dedup_key: str | None,
) -> tuple[bytes, bytes] | InvalidCall:
    sig_name = signal_name_of(type(payload))
    if sig_name is None:
        return _input_invalid(CallName.SIGNAL, 'payload', 'signal payload is not decorated with @horsies.signal', InvalidCallCode.SIGNAL_NOT_DECLARED)
    refused_match_key = text_refusal(CallName.SIGNAL, 'match_key', match_key)
    if refused_match_key is not None:
        return refused_match_key
    refused_dedup_key = text_refusal(CallName.SIGNAL, 'dedup_key', dedup_key)
    if refused_dedup_key is not None:
        return refused_dedup_key
    raw_payload = _encoded(payload, CallName.SIGNAL, 'payload', InvalidCallCode.PAYLOAD_REFUSED, declared=type(payload))
    if isinstance(raw_payload, InvalidCall):
        return raw_payload
    req = wo.SignalWorkflowReq(
        run=run.id._uuid,
        workflow=run._workflow_name or None,
        form=form_of_ref(run),
        signal=wo.SignalWorkflowReqSignal(
            name=sig_name,
            payload=raw_payload,
            match_key=wo.SignalWorkflowReqSignalMatchKey(declared=signal_match_key_rule_of(type(payload)), key=match_key),
            dedup_key=dedup_key,
        ),
    )
    return wo.encode_signal_workflow(req)


def decode_signal_reply(
    answered: bool,
    meta: bytes,
    values: bytes,
    run: AnyWorkflowRunRef,
    payload: Signal[Any],
) -> Signaled | NotSignaled | MaybeSignaled:
    reply_tp = extract_signal_reply_type(type(payload))
    if not answered:
        refusal = decode_refusal(meta, lost_decoder=lambda raw: decode_repeat_signal(raw, run.id, reply_tp))
        # SAFETY: the call's own decoder gives the narrow reason union of this call.
        return cast('Signaled | NotSignaled | MaybeSignaled', failed_write(refusal, WriteVerb.SIGNAL, decoder=lambda r: r))
    ans = wo.decode_signal_workflow_answer(meta, values)
    return Signaled(_signal_from_wire_ans(ans, run.id, reply_tp))


type _SignalAnswer = (
    wo.SignalWorkflowAns
    | wo.SignalOrStartWorkflowAnsSignaledOpenRunSignal
    | wo.CallAnswerAnsAppliedOutcomeSignalSentAnswer
    | wo.CallAnswerAnsAppliedOutcomeSignaledOpenRunAnswer
    | wo.RepeatAnsRepairedSignalWorkflowAnswer
    | wo.RepeatAnsRepairedSignalOrStartWorkflowAnswerSignaledOpenRunSignal
)
"""The answer of the core for a signal, in each answer that carries one."""


# SAFETY: `reply_tp` is the typing form of the reply type of a signal (any form); `_build_signal_obj` only asks `is_never_type` about it.
def _signal_from_wire_ans(
    ans: _SignalAnswer, run_id: WorkflowRunId, reply_tp: object
) -> SignalSent | SignalAwaitingReply[Any]:
    """The signal that `ans` names. `AlreadyApplied` finds the row of the first copy of the same call and gives its
    delivery and count. `Duplicate` finds the row of another call with the same dedup key and tells no delivery. Pure."""
    match ans:
        case (
            wo.SignalWorkflowAnsAccepted()
            | wo.SignalWorkflowAnsAlreadyApplied()
            | wo.SignalOrStartWorkflowAnsSignaledOpenRunSignalAccepted()
            | wo.SignalOrStartWorkflowAnsSignaledOpenRunSignalAlreadyApplied()
            | wo.CallAnswerAnsAppliedOutcomeSignalSentAnswerAccepted()
            | wo.CallAnswerAnsAppliedOutcomeSignalSentAnswerAlreadyApplied()
        ):
            delivery, waiting_in_buffer = _signal_delivery_from_wire(ans.delivery), ans.buffered
        case (
            wo.SignalWorkflowAnsDuplicate()
            | wo.SignalOrStartWorkflowAnsSignaledOpenRunSignalDuplicate()
            | wo.CallAnswerAnsAppliedOutcomeSignalSentAnswerDuplicate()
        ):
            delivery, waiting_in_buffer = SignalDelivery.DUPLICATE, None
        case _:
            assert_never(ans)
    sent = ans.sent
    return _build_signal_obj(
        run_id, delivery, waiting_in_buffer, ans.signal_seq, reply_tp, sent.receiver.retention_class_id, sent.dedup_digest
    )


# SAFETY: `input_val` is the caller's input of any type; `_encoded` refuses a value that cannot cross the wire before the call is built.
def build_signal_or_start_call(
    workflow: WorkflowDefinition,
    input_val: object,
    payload: Signal[Any],
    *,
    key: Once,
    match_key: str | None,
    dedup_key: str | None,
) -> tuple[bytes, bytes] | InvalidCall:
    sig_name = signal_name_of(type(payload))
    if sig_name is None:
        return _input_invalid(CallName.SIGNAL_OR_START, 'payload', 'signal payload is not decorated with @horsies.signal', InvalidCallCode.SIGNAL_NOT_DECLARED)
    plain_input = _encoded(input_val, CallName.SIGNAL_OR_START, 'input', declared=workflow._input_type)
    if isinstance(plain_input, InvalidCall):
        return plain_input
    refused_key = key_refusal(CallName.SIGNAL_OR_START, 'key', key)
    if refused_key is not None:
        return refused_key
    refused_match_key = text_refusal(CallName.SIGNAL_OR_START, 'match_key', match_key)
    if refused_match_key is not None:
        return refused_match_key
    refused_dedup_key = text_refusal(CallName.SIGNAL_OR_START, 'dedup_key', dedup_key)
    if refused_dedup_key is not None:
        return refused_dedup_key
    raw_payload = _encoded(payload, CallName.SIGNAL_OR_START, 'payload', InvalidCallCode.PAYLOAD_REFUSED, declared=type(payload))
    if isinstance(raw_payload, InvalidCall):
        return raw_payload
    rl = encode_run_limit(
        workflow._run_limit,
        input_val,
        wo.SignalOrStartWorkflowReqItemRunLimitWhole,
        wo.SignalOrStartWorkflowReqItemRunLimitInputField,
        wo.SignalOrStartWorkflowReqItemRunLimitCreatingRun,
        CallName.SIGNAL_OR_START,
        'input',
    )
    if isinstance(rl, InvalidCall):
        return rl
    req = wo.SignalOrStartWorkflowReq(
        workflow=wo.SignalOrStartWorkflowReqWorkflow(name=workflow.name, version=workflow.version, form=_form_of(workflow, wo.SignalOrStartWorkflowReqWorkflowFormGraph, wo.SignalOrStartWorkflowReqWorkflowFormDurableFunction)),
        trace=trace_of(wo.SignalOrStartWorkflowReqTrace),
        item=wo.SignalOrStartWorkflowReqItem(
            input=plain_input,
            priority=None,
            retention=None,
            due=wo.SignalOrStartWorkflowReqItemDueNow(),
            deadline=wo.SignalOrStartWorkflowReqItemDeadlineOfVersion(),
            key=_encode_once(key, wo.SignalOrStartWorkflowReqItemKey, wo.SignalOrStartWorkflowReqItemKeyKeepWindow, wo.SignalOrStartWorkflowReqItemKeyKeepForever),
            run_limit=rl,
        ),
        signal=wo.SignalOrStartWorkflowReqSignal(
            name=sig_name,
            payload=raw_payload,
            match_key=wo.SignalOrStartWorkflowReqSignalMatchKey(declared=signal_match_key_rule_of(type(payload)), key=match_key),
            dedup_key=dedup_key,
        ),
    )
    return wo.encode_signal_or_start_workflow(req)


def decode_signal_or_start_reply(
    answered: bool,
    meta: bytes,
    values: bytes,
    workflow: WorkflowDefinition,
    payload: Signal[Any],
) -> SignaledOpenRun | StartedWithSignal | NotSignaledOrStarted | MaybeSignaledOrStarted | KeyConflict[AnyWorkflowRunRef]:
    reply_tp = extract_signal_reply_type(type(payload))
    if not answered:
        # SAFETY: the call's own decoder gives the narrow reason union of this call.
        return cast('SignaledOpenRun | StartedWithSignal | NotSignaledOrStarted | MaybeSignaledOrStarted | KeyConflict[AnyWorkflowRunRef]', failed_write(
            decode_refusal(meta, lost_decoder=lambda raw: decode_repeat_sos(raw, workflow.ref, reply_tp)),
            WriteVerb.SIGNAL_OR_START,
            refs_of=_workflow_refs(workflow),
            conflict_ref_of=lambda run: workflow.ref(_as_workflow_run(run)),
            decoder=lambda r: r,
        ))

    ans = wo.decode_signal_or_start_workflow_answer(meta, values)
    return _sos_from_wire_ans(ans, workflow.ref, reply_tp)


# SAFETY: `reply_tp` is the typing form of the reply type of a signal (any form); `_build_signal_obj` only asks `is_never_type` about it.
def _sos_from_wire_ans(
    ans: wo.SignalOrStartWorkflowAns | wo.RepeatAnsRepairedSignalOrStartWorkflowAnswer,
    ref_of: Callable[[WorkflowRunId], AnyWorkflowRunRef],
    reply_tp: object,
) -> SignaledOpenRun[Any, Any] | StartedWithSignal[Any, Any]:
    """`ref_of` makes the ref of a run of the workflow. A run that an earlier copy of the call started is a start of the call."""
    wf_id = WorkflowRunId._from_uuid(ans.run)
    match ans:
        case (
            wo.SignalOrStartWorkflowAnsStartedWithSignal()
            | wo.SignalOrStartWorkflowAnsStartedByEarlierCopy()
            | wo.RepeatAnsRepairedSignalOrStartWorkflowAnswerStartedWithSignal()
            | wo.RepeatAnsRepairedSignalOrStartWorkflowAnswerStartedByEarlierCopy()
        ):
            sig_obj = _build_signal_obj(
                wf_id,
                _signal_delivery_from_wire(ans.delivery),
                ans.buffered,
                ans.signal_seq,
                reply_tp,
                ans.sent.receiver.retention_class_id,
                ans.sent.dedup_digest,
            )
            return StartedWithSignal(ref_of(wf_id), sig_obj)
        case (
            wo.SignalOrStartWorkflowAnsSignaledOpenRun()
            | wo.RepeatAnsRepairedSignalOrStartWorkflowAnswerSignaledOpenRun()
        ):
            return SignaledOpenRun(ref_of(wf_id), _signal_from_wire_ans(ans.signal, wf_id, reply_tp))
        case _:
            assert_never(ans)


def build_rerun_call(
    source: TaskRunRef[Any, Any, Any] | AnyWorkflowRunRef,
    *,
    reason: str,
    key: Once | None,
) -> tuple[bytes, bytes] | InvalidCall:
    refused_text = text_refusal(CallName.RERUN, 'reason', reason) or key_refusal(CallName.RERUN, 'key', key)
    if refused_text is not None:
        return refused_text
    if isinstance(source, TaskRunRef):
        req = wo.RerunTaskRunReq(
            source=source.id._uuid,
            reason=reason,
            key=_encode_once(key, wo.RerunTaskRunReqKey, wo.RerunTaskRunReqKeyKeepWindow, wo.RerunTaskRunReqKeyKeepForever),
            trace=trace_of(wo.RerunTaskRunReqTrace),
            task=source._task_name,
        )
        return wo.encode_rerun_task_run(req)
    of_graph = isinstance(source, GraphRunRef)
    workflow = (
        wo.RerunWorkflowRunReqWorkflow(
            name=source._workflow_name,
            version=source._workflow_version,
            form=(
                wo.RerunWorkflowRunReqWorkflowFormGraph()
                if of_graph
                else wo.RerunWorkflowRunReqWorkflowFormDurableFunction()
            ),
        )
        if source._workflow_name is not None and source._workflow_version is not None
        else None
    )
    wf_req = wo.RerunWorkflowRunReq(
        source=source.id._uuid,
        reason=reason,
        key=_encode_once(key, wo.RerunWorkflowRunReqKey, wo.RerunWorkflowRunReqKeyKeepWindow, wo.RerunWorkflowRunReqKeyKeepForever),
        trace=trace_of(wo.RerunWorkflowRunReqTrace),
        workflow=workflow,
        form=wo.RerunWorkflowRunReqFormGraph() if of_graph else wo.RerunWorkflowRunReqFormDurableFunction(),
    )
    return wo.encode_rerun_workflow_run(wf_req)


def _ref_for_rerun_task(source: TaskRunRef[Any, Any, Any], new_id: uuid.UUID) -> TaskRunRef[Any, Any, Any]:
    return TaskRunRef(TaskRunId._from_uuid(new_id), source._task_name, source._definition)


def _ref_for_rerun_wf(source: AnyWorkflowRunRef, new_id: uuid.UUID) -> AnyWorkflowRunRef:
    new_run = WorkflowRunId._from_uuid(new_id)
    if isinstance(source, GraphRunRef):
        return GraphRunRef(new_run, source._workflow_name, source._workflow_version, source._definition)
    return DurableRunRef(new_run, source._workflow_name, source._workflow_version, source._definition)


def rerun_replayed(
    answer: wo.RerunTaskRunAns
    | wo.RerunWorkflowRunAnsAnswer
    | wo.RepeatAnsRepairedRerunTaskRunAnswer
    | wo.RepeatAnsRepairedRerunWorkflowRunAnswerAnswer,
) -> bool:
    """Whether the key of a rerun named the run of an earlier, equal rerun (`already_rerun`). A repeat of a committed
    rerun answers what the first call answered: the core gives that in `replayed`."""
    match answer:
        case (
            wo.RerunTaskRunAnsEnqueued()
            | wo.RerunWorkflowRunAnsAnswerStarted()
            | wo.RepeatAnsRepairedRerunTaskRunAnswerEnqueued()
        ):
            return False
        case (
            wo.RerunTaskRunAnsKeyReplayed()
            | wo.RerunWorkflowRunAnsAnswerKeyReplayed()
            | wo.RepeatAnsRepairedRerunTaskRunAnswerKeyReplayed()
        ):
            return True
        case (
            wo.RerunTaskRunAnsAlreadyApplied(replayed=replayed)
            | wo.RerunWorkflowRunAnsAnswerAlreadyApplied(replayed=replayed)
            | wo.RepeatAnsRepairedRerunTaskRunAnswerAlreadyApplied(replayed=replayed)
        ):
            return replayed
        case _:
            assert_never(answer)


def decode_rerun_reply(
    answered: bool,
    meta: bytes,
    values: bytes,
    source: TaskRunRef[Any, Any, Any] | AnyWorkflowRunRef,
) -> Rerun | NotRerun | MaybeRerun | KeyConflict[AnyRunRef]:
    def refs_of(ids: RunIds) -> tuple[AnyRunRef, ...]:
        if isinstance(source, TaskRunRef):
            return tuple(_ref_for_rerun_task(source, i._uuid) for i in ids if isinstance(i, TaskRunId))
        return tuple(_ref_for_rerun_wf(source, i._uuid) for i in ids if isinstance(i, WorkflowRunId))

    def conflict_ref_of(run: TaskRunId | WorkflowRunId) -> AnyRunRef:
        return _ref_for_rerun_task(source, run._uuid) if isinstance(source, TaskRunRef) else _ref_for_rerun_wf(source, run._uuid)

    if isinstance(source, TaskRunRef):
        if not answered:
            # SAFETY: the call's own decoder gives the narrow reason union of this call.
            return cast('Rerun | NotRerun | MaybeRerun | KeyConflict[AnyRunRef]', failed_write(
                decode_refusal(meta, lost_decoder=lambda raw: decode_repeat_task_rerun(raw, source)),
                WriteVerb.RERUN,
                refs_of=refs_of,
                conflict_ref_of=conflict_ref_of,
                decoder=lambda r: r,
            ))

        ans = wo.decode_rerun_task_run_answer(meta, values)
        return Rerun(_ref_for_rerun_task(source, ans.run), rerun_replayed(ans))
    if not answered:
        # SAFETY: the call's own decoder gives the narrow reason union of this call.
        return cast('Rerun | NotRerun | MaybeRerun | KeyConflict[AnyRunRef]', failed_write(
            decode_refusal(meta, lost_decoder=lambda raw: decode_repeat_wf_rerun(raw, source)),
            WriteVerb.RERUN,
            refs_of=refs_of,
            conflict_ref_of=conflict_ref_of,
            decoder=lambda r: r,
        ))

    wf_ans = wo.decode_rerun_workflow_run_answer(meta, values).answer
    return Rerun(_ref_for_rerun_wf(source, wf_ans.run), rerun_replayed(wf_ans))


def build_run_for_key_call(
    definition: Task[Any, Any, Any] | WorkflowDefinition, key: str
) -> tuple[bytes, bytes] | InvalidCall:
    refused_key = text_refusal(CallName.RUN_FOR_KEY, 'key', key)
    if refused_key is not None:
        return refused_key

    if isinstance(definition, Task):
        return wo.encode_task_run_for_key(wo.TaskRunForKeyReq(task=definition.name, key=key))
    return wo.encode_workflow_run_for_key(wo.WorkflowRunForKeyReq(workflow=definition.name, key=key))


type FoundTaskKeyRun = Found[KeyedRunOpen[TaskRunRef[Any, Any, Any]] | KeyedRunEnded[TaskRunRef[Any, Any, Any]]]
type FoundWorkflowKeyRun = Found[
    KeyedRunOpen[DurableRunRef[Any, Any, Any] | GraphRunRef[Any, Any]]
    | KeyedRunEnded[DurableRunRef[Any, Any, Any] | GraphRunRef[Any, Any]]
]


def _keyed_run[R](run: R, end: str | None) -> KeyedRunOpen[R] | KeyedRunEnded[R]:
    return KeyedRunOpen(run) if end is None else KeyedRunEnded(run, run_end_kind_of(end, 'wire.keyed_run'))


def decode_run_for_key_reply(
    answered: bool,
    meta: bytes,
    values: bytes,
    definition: Task[Any, Any, Any] | WorkflowDefinition,
) -> NotRead | NoRunForKey | FoundTaskKeyRun | FoundWorkflowKeyRun:
    if not answered:
        return not_read(decode_refusal(meta), CallName.RUN_FOR_KEY, lambda r: r)
    if isinstance(definition, Task):
        ans = wo.decode_task_run_for_key_answer(meta, values)
        match ans:
            case wo.TaskRunForKeyAnsNoKeyRow():
                return NoRunForKey()
            case wo.TaskRunForKeyAnsFound(run=run, end=end):
                return Found(_keyed_run(definition.ref(TaskRunId._from_uuid(run)), end))
            case _:
                assert_never(ans)
    wf_ans = wo.decode_workflow_run_for_key_answer(meta, values)
    match wf_ans:
        case wo.WorkflowRunForKeyAnsNoKeyRow():
            return NoRunForKey()
        case wo.WorkflowRunForKeyAnsFound(run=run, version=version, end=end):
            return Found(_keyed_run(definition.ref(WorkflowRunId._from_uuid(run))._of_version(version), end))
        case _:
            assert_never(wf_ans)


# --- Caller transactions: the requests (the answers are read in `held_calls.py`)


def _encode_db[H, A](database: str | None, horsies_cls: type[H], app_cls: Callable[..., A]) -> H | A:
    if database is None:
        return horsies_cls()
    return app_cls(name=database)


# SAFETY: `input_val` is the caller's input of any type; `_encoded` refuses a value that cannot cross the wire before the call is built.
def build_send_in_caller_call(
    database: str | None,
    task: SentTask,
    input_val: object,
    *,
    key: Once | None,
    start_by: StartBy | None,
    delay: timedelta | datetime | None,
    priority: int | None,
    retention: Retention | None,
    queue: Queue | None,
) -> tuple[bytes, bytes] | InvalidCall:
    plain_input = _encoded(input_val, CallName.SEND, 'input', declared=task._input_type)
    if isinstance(plain_input, InvalidCall):
        return plain_input
    zone_refusal = send_times_refused(CallName.SEND, delay, start_by)
    if zone_refusal is not None:
        return zone_refusal
    refused_key = key_refusal(CallName.SEND, 'key', key)
    if refused_key is not None:
        return refused_key
    rl = encode_run_limit(
        _run_limit_to_send(task),
        input_val,
        wo.SendTaskInCallerReqCallItemRunLimitWhole,
        wo.SendTaskInCallerReqCallItemRunLimitInputField,
        wo.SendTaskInCallerReqCallItemRunLimitCreatingRun,
        CallName.SEND,
        'input',
    )
    if isinstance(rl, InvalidCall):
        return rl
    req = wo.SendTaskInCallerReq(
        database=_encode_db(database, wo.SendTaskInCallerReqDatabaseHorsies, wo.SendTaskInCallerReqDatabaseApp),
        call=wo.SendTaskInCallerReqCall(
            task=wo.SendTaskInCallerReqCallTask(name=task.name),
            trace=trace_of(wo.SendTaskInCallerReqCallTrace),
            item=wo.SendTaskInCallerReqCallItem(
                input=plain_input,
                priority=priority,
                queue=queue.name if queue is not None else None,
                retention=_encode_opt_ret(retention, wo.SendTaskInCallerReqCallItemRetentionDays, wo.SendTaskInCallerReqCallItemRetentionForever),
                due=_encode_due(delay, wo.SendTaskInCallerReqCallItemDueNow, wo.SendTaskInCallerReqCallItemDueAt, wo.SendTaskInCallerReqCallItemDueAfter),
                deadline=_encode_task_deadline(start_by, wo.SendTaskInCallerReqCallItemDeadlineAt, wo.SendTaskInCallerReqCallItemDeadlineAfterDue),
                key=_encode_once(key, wo.SendTaskInCallerReqCallItemKey, wo.SendTaskInCallerReqCallItemKeyKeepWindow, wo.SendTaskInCallerReqCallItemKeyKeepForever),
                run_limit=rl,
            ),
        ),
    )
    return wo.encode_send_task_in_caller(req)


def build_send_batch_in_caller_call(
    database: str | None, task: SentTask, items: Sequence[SendItem[Any] | KeyedSendItem[Any]]
) -> tuple[bytes, bytes] | BatchItemRefused:
    run_limit = _run_limit_to_send(task)
    per_item_limit = _run_limit_depends_on_input(run_limit)
    static_rl = (
        None
        if per_item_limit
        else encode_run_limit(
            run_limit,
            None,
            wo.SendTaskBatchInCallerReqCallItemsItemRunLimitWhole,
            wo.SendTaskBatchInCallerReqCallItemsItemRunLimitInputField,
            wo.SendTaskBatchInCallerReqCallItemsItemRunLimitCreatingRun,
            CallName.SEND_BATCH,
            'input',
        )
    )
    wire_items: list[wo.SendTaskBatchInCallerReqCallItemsItem] = []
    for index, it in enumerate(items):
        plain_input = _encoded(it._input, CallName.SEND_BATCH, 'input', declared=task._input_type)
        if isinstance(plain_input, InvalidCall):
            return _refused_item(index, plain_input)
        zone_refusal = send_times_refused(CallName.SEND_BATCH, it._delay, it._start_by)
        if zone_refusal is not None:
            return _refused_item(index, zone_refusal)
        refused_key = key_refusal(CallName.SEND_BATCH, 'key', getattr(it, '_key', None))
        if refused_key is not None:
            return _refused_item(index, refused_key)
        rl = (
            encode_run_limit(
                run_limit,
                it._input,
                wo.SendTaskBatchInCallerReqCallItemsItemRunLimitWhole,
                wo.SendTaskBatchInCallerReqCallItemsItemRunLimitInputField,
                wo.SendTaskBatchInCallerReqCallItemsItemRunLimitCreatingRun,
                CallName.SEND_BATCH,
                'input',
            )
            if per_item_limit
            else static_rl
        )
        if isinstance(rl, InvalidCall):
            return _refused_item(index, rl)
        wire_items.append(
            wo.SendTaskBatchInCallerReqCallItemsItem(
                input=plain_input,
                priority=it._priority,
                queue=it._queue.name if it._queue is not None else None,
                retention=_encode_opt_ret(it._retention, wo.SendTaskBatchInCallerReqCallItemsItemRetentionDays, wo.SendTaskBatchInCallerReqCallItemsItemRetentionForever),
                due=_encode_due(it._delay, wo.SendTaskBatchInCallerReqCallItemsItemDueNow, wo.SendTaskBatchInCallerReqCallItemsItemDueAt, wo.SendTaskBatchInCallerReqCallItemsItemDueAfter),
                deadline=_encode_task_deadline(it._start_by, wo.SendTaskBatchInCallerReqCallItemsItemDeadlineAt, wo.SendTaskBatchInCallerReqCallItemsItemDeadlineAfterDue),
                key=_encode_once(it._key, wo.SendTaskBatchInCallerReqCallItemsItemKey, wo.SendTaskBatchInCallerReqCallItemsItemKeyKeepWindow, wo.SendTaskBatchInCallerReqCallItemsItemKeyKeepForever),
                run_limit=rl,
            )
        )
    req = wo.SendTaskBatchInCallerReq(
        database=_encode_db(database, wo.SendTaskBatchInCallerReqDatabaseHorsies, wo.SendTaskBatchInCallerReqDatabaseApp),
        call=wo.SendTaskBatchInCallerReqCall(
            task=wo.SendTaskBatchInCallerReqCallTask(name=task.name),
            trace=trace_of(wo.SendTaskBatchInCallerReqCallTrace),
            items=wire_items,
        ),
    )
    return wo.encode_send_task_batch_in_caller(req)


# SAFETY: `input_val` is the caller's input of any type; `_encoded` refuses a value that cannot cross the wire before the call is built.
def build_start_in_caller_call(
    database: str | None,
    workflow: WorkflowDefinition,
    input_val: object,
    *,
    key: Once | None,
    deadline: timedelta | None,
    delay: timedelta | datetime | None,
    priority: int | None,
    retention: Retention | None,
) -> tuple[bytes, bytes] | InvalidCall:
    plain_input = _encoded(input_val, CallName.START, 'input', declared=workflow._input_type)
    if isinstance(plain_input, InvalidCall):
        return plain_input
    zone_refusal = start_times_refused(CallName.START, delay, deadline)
    if zone_refusal is not None:
        return zone_refusal
    refused_key = key_refusal(CallName.START, 'key', key)
    if refused_key is not None:
        return refused_key
    rl = encode_run_limit(
        workflow._run_limit,
        input_val,
        wo.StartWorkflowInCallerReqCallItemRunLimitWhole,
        wo.StartWorkflowInCallerReqCallItemRunLimitInputField,
        wo.StartWorkflowInCallerReqCallItemRunLimitCreatingRun,
        CallName.START,
        'input',
    )
    if isinstance(rl, InvalidCall):
        return rl
    req = wo.StartWorkflowInCallerReq(
        database=_encode_db(database, wo.StartWorkflowInCallerReqDatabaseHorsies, wo.StartWorkflowInCallerReqDatabaseApp),
        call=wo.StartWorkflowInCallerReqCall(
            workflow=wo.StartWorkflowInCallerReqCallWorkflow(name=workflow.name, version=workflow.version, form=_form_of(workflow, wo.StartWorkflowInCallerReqCallWorkflowFormGraph, wo.StartWorkflowInCallerReqCallWorkflowFormDurableFunction)),
            trace=trace_of(wo.StartWorkflowInCallerReqCallTrace),
            item=wo.StartWorkflowInCallerReqCallItem(
                input=plain_input,
                priority=priority,
                retention=_encode_opt_ret(retention, wo.StartWorkflowInCallerReqCallItemRetentionDays, wo.StartWorkflowInCallerReqCallItemRetentionForever),
                due=_encode_due(delay, wo.StartWorkflowInCallerReqCallItemDueNow, wo.StartWorkflowInCallerReqCallItemDueAt, wo.StartWorkflowInCallerReqCallItemDueAfter),
                deadline=_encode_wf_deadline(deadline, wo.StartWorkflowInCallerReqCallItemDeadlineOfVersion, wo.StartWorkflowInCallerReqCallItemDeadlineAt, wo.StartWorkflowInCallerReqCallItemDeadlineAfterDue),
                key=_encode_once(key, wo.StartWorkflowInCallerReqCallItemKey, wo.StartWorkflowInCallerReqCallItemKeyKeepWindow, wo.StartWorkflowInCallerReqCallItemKeyKeepForever),
                run_limit=rl,
            ),
        ),
    )
    return wo.encode_start_workflow_in_caller(req)


def build_start_batch_in_caller_call(
    database: str | None, workflow: WorkflowDefinition, items: Sequence[StartItem[Any] | KeyedStartItem[Any]]
) -> tuple[bytes, bytes] | BatchItemRefused:
    run_limit = workflow._run_limit
    per_item_limit = _run_limit_depends_on_input(run_limit)
    static_rl = (
        None
        if per_item_limit
        else encode_run_limit(
            run_limit,
            None,
            wo.StartWorkflowBatchInCallerReqCallItemsItemRunLimitWhole,
            wo.StartWorkflowBatchInCallerReqCallItemsItemRunLimitInputField,
            wo.StartWorkflowBatchInCallerReqCallItemsItemRunLimitCreatingRun,
            CallName.START_BATCH,
            'input',
        )
    )
    wire_items: list[wo.StartWorkflowBatchInCallerReqCallItemsItem] = []
    for index, it in enumerate(items):
        plain_input = _encoded(it._input, CallName.START_BATCH, 'input', declared=workflow._input_type)
        if isinstance(plain_input, InvalidCall):
            return _refused_item(index, plain_input)
        zone_refusal = start_times_refused(CallName.START_BATCH, it._delay, it._deadline)
        if zone_refusal is not None:
            return _refused_item(index, zone_refusal)
        refused_key = key_refusal(CallName.START_BATCH, 'key', getattr(it, '_key', None))
        if refused_key is not None:
            return _refused_item(index, refused_key)
        rl = (
            encode_run_limit(
                run_limit,
                it._input,
                wo.StartWorkflowBatchInCallerReqCallItemsItemRunLimitWhole,
                wo.StartWorkflowBatchInCallerReqCallItemsItemRunLimitInputField,
                wo.StartWorkflowBatchInCallerReqCallItemsItemRunLimitCreatingRun,
                CallName.START_BATCH,
                'input',
            )
            if per_item_limit
            else static_rl
        )
        if isinstance(rl, InvalidCall):
            return _refused_item(index, rl)
        wire_items.append(
            wo.StartWorkflowBatchInCallerReqCallItemsItem(
                input=plain_input,
                priority=it._priority,
                retention=_encode_opt_ret(it._retention, wo.StartWorkflowBatchInCallerReqCallItemsItemRetentionDays, wo.StartWorkflowBatchInCallerReqCallItemsItemRetentionForever),
                due=_encode_due(it._delay, wo.StartWorkflowBatchInCallerReqCallItemsItemDueNow, wo.StartWorkflowBatchInCallerReqCallItemsItemDueAt, wo.StartWorkflowBatchInCallerReqCallItemsItemDueAfter),
                deadline=_encode_wf_deadline(it._deadline, wo.StartWorkflowBatchInCallerReqCallItemsItemDeadlineOfVersion, wo.StartWorkflowBatchInCallerReqCallItemsItemDeadlineAt, wo.StartWorkflowBatchInCallerReqCallItemsItemDeadlineAfterDue),
                key=_encode_once(it._key, wo.StartWorkflowBatchInCallerReqCallItemsItemKey, wo.StartWorkflowBatchInCallerReqCallItemsItemKeyKeepWindow, wo.StartWorkflowBatchInCallerReqCallItemsItemKeyKeepForever),
                run_limit=rl,
            )
        )
    req = wo.StartWorkflowBatchInCallerReq(
        database=_encode_db(database, wo.StartWorkflowBatchInCallerReqDatabaseHorsies, wo.StartWorkflowBatchInCallerReqDatabaseApp),
        call=wo.StartWorkflowBatchInCallerReqCall(
            workflow=wo.StartWorkflowBatchInCallerReqCallWorkflow(name=workflow.name, version=workflow.version, form=_form_of(workflow, wo.StartWorkflowBatchInCallerReqCallWorkflowFormGraph, wo.StartWorkflowBatchInCallerReqCallWorkflowFormDurableFunction)),
            trace=trace_of(wo.StartWorkflowBatchInCallerReqCallTrace),
            items=wire_items,
        ),
    )
    return wo.encode_start_workflow_batch_in_caller(req)


def build_signal_in_caller_call(
    database: str | None,
    run: AnyWorkflowRunRef,
    payload: Signal[Any],
    *,
    match_key: str | None,
    dedup_key: str | None,
) -> tuple[bytes, bytes] | InvalidCall:
    sig_name = signal_name_of(type(payload))
    if sig_name is None:
        return _input_invalid(CallName.SIGNAL, 'payload', 'signal payload is not decorated with @horsies.signal', InvalidCallCode.SIGNAL_NOT_DECLARED)
    refused_match_key = text_refusal(CallName.SIGNAL, 'match_key', match_key)
    if refused_match_key is not None:
        return refused_match_key
    refused_dedup_key = text_refusal(CallName.SIGNAL, 'dedup_key', dedup_key)
    if refused_dedup_key is not None:
        return refused_dedup_key
    raw_payload = _encoded(payload, CallName.SIGNAL, 'payload', InvalidCallCode.PAYLOAD_REFUSED, declared=type(payload))
    if isinstance(raw_payload, InvalidCall):
        return raw_payload
    req = wo.SignalWorkflowInCallerReq(
        database=_encode_db(database, wo.SignalWorkflowInCallerReqDatabaseHorsies, wo.SignalWorkflowInCallerReqDatabaseApp),
        call=wo.SignalWorkflowInCallerReqCall(
            run=run.id._uuid,
            workflow=run._workflow_name or None,
            form=form_of_ref(run),
            signal=wo.SignalWorkflowInCallerReqCallSignal(
                name=sig_name,
                payload=raw_payload,
                match_key=wo.SignalWorkflowInCallerReqCallSignalMatchKey(declared=signal_match_key_rule_of(type(payload)), key=match_key),
                dedup_key=dedup_key,
            ),
        ),
    )
    return wo.encode_signal_workflow_in_caller(req)


# SAFETY: `input_val` is the caller's input of any type; `_encoded` refuses a value that cannot cross the wire before the call is built.
def build_signal_or_start_in_caller_call(
    database: str | None,
    workflow: WorkflowDefinition,
    input_val: object,
    payload: Signal[Any],
    *,
    key: Once,
    match_key: str | None,
    dedup_key: str | None,
) -> tuple[bytes, bytes] | InvalidCall:
    sig_name = signal_name_of(type(payload))
    if sig_name is None:
        return _input_invalid(CallName.SIGNAL_OR_START, 'payload', 'signal payload is not decorated with @horsies.signal', InvalidCallCode.SIGNAL_NOT_DECLARED)
    plain_input = _encoded(input_val, CallName.SIGNAL_OR_START, 'input', declared=workflow._input_type)
    if isinstance(plain_input, InvalidCall):
        return plain_input
    refused_key = key_refusal(CallName.SIGNAL_OR_START, 'key', key)
    if refused_key is not None:
        return refused_key
    refused_match_key = text_refusal(CallName.SIGNAL_OR_START, 'match_key', match_key)
    if refused_match_key is not None:
        return refused_match_key
    refused_dedup_key = text_refusal(CallName.SIGNAL_OR_START, 'dedup_key', dedup_key)
    if refused_dedup_key is not None:
        return refused_dedup_key
    raw_payload = _encoded(payload, CallName.SIGNAL_OR_START, 'payload', InvalidCallCode.PAYLOAD_REFUSED, declared=type(payload))
    if isinstance(raw_payload, InvalidCall):
        return raw_payload
    rl = encode_run_limit(
        workflow._run_limit,
        input_val,
        wo.SignalOrStartWorkflowInCallerReqCallItemRunLimitWhole,
        wo.SignalOrStartWorkflowInCallerReqCallItemRunLimitInputField,
        wo.SignalOrStartWorkflowInCallerReqCallItemRunLimitCreatingRun,
        CallName.SIGNAL_OR_START,
        'input',
    )
    if isinstance(rl, InvalidCall):
        return rl
    req = wo.SignalOrStartWorkflowInCallerReq(
        database=_encode_db(database, wo.SignalOrStartWorkflowInCallerReqDatabaseHorsies, wo.SignalOrStartWorkflowInCallerReqDatabaseApp),
        call=wo.SignalOrStartWorkflowInCallerReqCall(
            workflow=wo.SignalOrStartWorkflowInCallerReqCallWorkflow(name=workflow.name, version=workflow.version, form=_form_of(workflow, wo.SignalOrStartWorkflowInCallerReqCallWorkflowFormGraph, wo.SignalOrStartWorkflowInCallerReqCallWorkflowFormDurableFunction)),
            trace=trace_of(wo.SignalOrStartWorkflowInCallerReqCallTrace),
            item=wo.SignalOrStartWorkflowInCallerReqCallItem(
                input=plain_input,
                priority=None,
                retention=None,
                due=wo.SignalOrStartWorkflowInCallerReqCallItemDueNow(),
                deadline=wo.SignalOrStartWorkflowInCallerReqCallItemDeadlineOfVersion(),
                key=_encode_once(key, wo.SignalOrStartWorkflowInCallerReqCallItemKey, wo.SignalOrStartWorkflowInCallerReqCallItemKeyKeepWindow, wo.SignalOrStartWorkflowInCallerReqCallItemKeyKeepForever),
                run_limit=rl,
            ),
            signal=wo.SignalOrStartWorkflowInCallerReqCallSignal(
                name=sig_name,
                payload=raw_payload,
                match_key=wo.SignalOrStartWorkflowInCallerReqCallSignalMatchKey(declared=signal_match_key_rule_of(type(payload)), key=match_key),
                dedup_key=dedup_key,
            ),
        ),
    )
    return wo.encode_signal_or_start_workflow_in_caller(req)


def build_rerun_in_caller_call(
    database: str | None,
    source: TaskRunRef[Any, Any, Any] | AnyWorkflowRunRef,
    *,
    reason: str,
    key: Once | None,
) -> tuple[bytes, bytes] | InvalidCall:
    refused_text = text_refusal(CallName.RERUN, 'reason', reason) or key_refusal(CallName.RERUN, 'key', key)
    if refused_text is not None:
        return refused_text
    if isinstance(source, TaskRunRef):
        req = wo.RerunTaskRunInCallerReq(
            database=_encode_db(database, wo.RerunTaskRunInCallerReqDatabaseHorsies, wo.RerunTaskRunInCallerReqDatabaseApp),
            call=wo.RerunTaskRunInCallerReqCall(
                source=source.id._uuid,
                reason=reason,
                key=_encode_once(key, wo.RerunTaskRunInCallerReqCallKey, wo.RerunTaskRunInCallerReqCallKeyKeepWindow, wo.RerunTaskRunInCallerReqCallKeyKeepForever),
                trace=trace_of(wo.RerunTaskRunInCallerReqCallTrace),
                task=source._task_name or None,
            ),
        )
        return wo.encode_rerun_task_run_in_caller(req)
    workflow_form = (
        wo.RerunWorkflowRunInCallerReqCallWorkflowFormGraph()
        if isinstance(source, GraphRunRef)
        else wo.RerunWorkflowRunInCallerReqCallWorkflowFormDurableFunction()
    )
    workflow = (
        wo.RerunWorkflowRunInCallerReqCallWorkflow(
            name=source._workflow_name,
            version=source._workflow_version,
            form=workflow_form,
        )
        if source._workflow_name is not None and source._workflow_version is not None
        else None
    )
    wf_req = wo.RerunWorkflowRunInCallerReq(
        database=_encode_db(database, wo.RerunWorkflowRunInCallerReqDatabaseHorsies, wo.RerunWorkflowRunInCallerReqDatabaseApp),
        call=wo.RerunWorkflowRunInCallerReqCall(
            source=source.id._uuid,
            reason=reason,
            key=_encode_once(key, wo.RerunWorkflowRunInCallerReqCallKey, wo.RerunWorkflowRunInCallerReqCallKeyKeepWindow, wo.RerunWorkflowRunInCallerReqCallKeyKeepForever),
            trace=trace_of(wo.RerunWorkflowRunInCallerReqCallTrace),
            workflow=workflow,
            form=(
                wo.RerunWorkflowRunInCallerReqCallFormGraph()
                if isinstance(source, GraphRunRef)
                else wo.RerunWorkflowRunInCallerReqCallFormDurableFunction()
            ),
        ),
    )
    return wo.encode_rerun_workflow_run_in_caller(wf_req)


# --- Repeat decoders


def _call_of_repaired(repaired: wo.RepeatAnsRepaired) -> str:
    """The call that the repeat repaired, in words. Pure."""
    match repaired:
        case wo.RepeatAnsRepairedSendTask():
            return 'send'
        case wo.RepeatAnsRepairedSendTaskBatch():
            return 'send_batch'
        case wo.RepeatAnsRepairedStartWorkflow():
            return 'start'
        case wo.RepeatAnsRepairedStartWorkflowBatch():
            return 'start_batch'
        case wo.RepeatAnsRepairedSignalWorkflow():
            return 'signal'
        case wo.RepeatAnsRepairedSignalOrStartWorkflow():
            return 'signal_or_start'
        case wo.RepeatAnsRepairedRerunTaskRun():
            return 'rerun of a task run'
        case wo.RepeatAnsRepairedRerunWorkflowRun():
            return 'rerun of a workflow run'
        case _:
            assert_never(repaired)


# SAFETY: `raw` is the `repaired` answer of the core for a repeat: `decode_repeat_reply` gives a decoder nothing else.
def repaired_of_other_call(lost: str, raw: object) -> HorsiesDefect:
    """A defect for the repaired answer of a repeat that is not the answer of the `lost` call."""
    # SAFETY: the core answers a repeat with a member of `wo.RepeatAnsRepaired`.
    repaired = _call_of_repaired(cast('wo.RepeatAnsRepaired', raw))
    return HorsiesDefect('repeat', f'the repeat of a lost {lost} got the answer of a {repaired} ({type(raw).__name__})')


# SAFETY: `raw` is the `repaired` answer of the core for a repeat; the `isinstance` check below refuses every class but the repaired answer of a lost send.
def decode_repeat_task_send(raw: object, task: Task[Any, Any, Any]) -> Sent[Any]:
    if not isinstance(raw, wo.RepeatAnsRepairedSendTask):
        raise repaired_of_other_call('send', raw)
    item = raw.answer.item
    return Sent(task.ref(TaskRunId._from_uuid(item.run)), send_replayed(item))


# SAFETY: `raw` is the `repaired` answer of the core for a repeat; the `isinstance` check below refuses every class but the repaired answer of a lost start.
def decode_repeat_workflow_start(raw: object, workflow: WorkflowDefinition) -> Started[Any]:
    if not isinstance(raw, wo.RepeatAnsRepairedStartWorkflow):
        raise repaired_of_other_call('start', raw)
    item = raw.answer.answer.item
    return Started(workflow.ref(WorkflowRunId._from_uuid(item.run)), start_replayed(item))


# SAFETY: `raw` is the `repaired` answer of the core for a repeat; the `isinstance` check below refuses every class but the repaired answer of a lost send_batch.
def decode_repeat_task_batch(raw: object, task: Task[Any, Any, Any]) -> BatchSent[Any]:
    if not isinstance(raw, wo.RepeatAnsRepairedSendTaskBatch):
        raise repaired_of_other_call('send_batch', raw)
    return BatchSent(
        tuple(Sent(task.ref(TaskRunId._from_uuid(it.run)), send_replayed(it)) for it in raw.answer.items)
    )


# SAFETY: `raw` is the `repaired` answer of the core for a repeat; the `isinstance` check below refuses every class but the repaired answer of a lost start_batch.
def decode_repeat_wf_batch(raw: object, wf: WorkflowDefinition) -> BatchStarted[Any]:
    if not isinstance(raw, wo.RepeatAnsRepairedStartWorkflowBatch):
        raise repaired_of_other_call('start_batch', raw)
    return BatchStarted(
        tuple(Started(wf.ref(WorkflowRunId._from_uuid(it.run)), start_replayed(it)) for it in raw.answer.answer.items)
    )


# SAFETY: `raw` is the `repaired` answer of the core for a repeat; the `isinstance` check below refuses every class but the repaired answer of a lost signal. `reply_tp` is the typing form of the reply type of the signal (any form).
def decode_repeat_signal(raw: object, run_id: WorkflowRunId, reply_tp: object) -> Signaled[Any]:
    if not isinstance(raw, wo.RepeatAnsRepairedSignalWorkflow):
        raise repaired_of_other_call('signal', raw)
    return Signaled(_signal_from_wire_ans(raw.answer, run_id, reply_tp))


# SAFETY: `raw` is the `repaired` answer of the core for a repeat; the `isinstance` check below refuses every class but the repaired answer of a lost signal_or_start. `reply_tp` is the typing form of the reply type of the signal (any form).
def decode_repeat_sos(
    raw: object, ref_of: Callable[[WorkflowRunId], AnyWorkflowRunRef], reply_tp: object
) -> SignaledOpenRun[Any, Any] | StartedWithSignal[Any, Any]:
    if not isinstance(raw, wo.RepeatAnsRepairedSignalOrStartWorkflow):
        raise repaired_of_other_call('signal_or_start', raw)
    return _sos_from_wire_ans(raw.answer, ref_of, reply_tp)


# SAFETY: `raw` is the `repaired` answer of the core for a repeat; the `isinstance` check below refuses every class but the repaired answer of a lost rerun of a task run.
def decode_repeat_task_rerun(raw: object, src: TaskRunRef[Any, Any, Any]) -> Rerun[Any]:
    if not isinstance(raw, wo.RepeatAnsRepairedRerunTaskRun):
        raise repaired_of_other_call('rerun of a task run', raw)
    return Rerun(_ref_for_rerun_task(src, raw.answer.run), rerun_replayed(raw.answer))


# SAFETY: `raw` is the `repaired` answer of the core for a repeat; the `isinstance` check below refuses every class but the repaired answer of a lost rerun of a workflow run.
def decode_repeat_wf_rerun(raw: object, src: AnyWorkflowRunRef) -> Rerun[Any]:
    if not isinstance(raw, wo.RepeatAnsRepairedRerunWorkflowRun):
        raise repaired_of_other_call('rerun of a workflow run', raw)
    return Rerun(_ref_for_rerun_wf(src, raw.answer.answer.run), rerun_replayed(raw.answer.answer))


type LostWrite = (
    MaybeSent[AnyTaskRunRef, MaybeReason]
    | MaybeBatchSent[AnyTaskRunRef, MaybeReason]
    | MaybeStarted[AnyWorkflowRunRef, MaybeReason]
    | MaybeBatchStarted[AnyWorkflowRunRef, MaybeReason]
    | MaybeSignaled[SignalSent, MaybeReason]
    | MaybeSignaledOrStarted[AnyWorkflowRunRef, SignalSent, MaybeReason]
    | MaybeRerun[AnyRunRef, MaybeReason]
)
type RepeatReply = (
    RepairedWrite
    | NotSent
    | NotStarted
    | NotSignaled
    | NotSignaledOrStarted
    | KeyConflict[AnyWorkflowRunRef]
    | NotRerun
    | MaybeSent
    | MaybeBatchSent
    | MaybeStarted
    | MaybeBatchStarted
    | MaybeSignaled
    | MaybeSignaledOrStarted
    | MaybeRerun
)


def _runs_of_lost_write(maybe: LostWrite) -> tuple[AnyRunRef, ...]:
    """The typed refs of the runs that the lost write would have made (none for a signal)."""
    match maybe:
        case MaybeSent() | MaybeStarted() | MaybeSignaledOrStarted() | MaybeRerun():
            return (maybe.run,)
        case MaybeBatchSent() | MaybeBatchStarted():
            return tuple(maybe.runs)
        case MaybeSignaled():
            return ()


def _conflict_refs_of(maybe: LostWrite) -> Callable[[TaskRunId | WorkflowRunId], AnyRunRef] | None:
    """Makes the ref of the run of a key conflict. Only a `signal_or_start` has a key among the writes that `app.repeat`
    takes; for each other write a key conflict is a defect."""
    if not isinstance(maybe, MaybeSignaledOrStarted):
        return None
    source = maybe.run
    return lambda run: _ref_for_rerun_wf(source, _as_workflow_run(run)._uuid)


def decode_repeat_reply(
    answered: bool, meta: bytes, values: bytes, maybe: LostWrite, *, verb: WriteVerb
) -> RepeatReply:
    """The answer of `app.repeat(maybe)`: the repaired outcome, or the failed outcome of the repeat itself."""
    decoder = maybe._decoder
    refs = _runs_of_lost_write(maybe)
    if not answered:
        # SAFETY: the call's own decoder gives the narrow reason union of this call.
        return cast('RepeatReply', failed_write(
            decode_refusal(meta, lost_decoder=decoder),
            verb,
            refs_of=lambda _ids: refs,
            conflict_ref_of=_conflict_refs_of(maybe),
            decoder=lambda r: r,
            lost_text=maybe._text,
        ))

    ans = wo.decode_repeat_answer(meta, values)
    if decoder is None:
        raise _core_fact_missing('repeat', 'the lost call was read back without its answer type')
    return decoder(ans.repaired)


# --- Attempt-scoped wire operations


def build_write_output_call(task_run_uuid: uuid.UUID, retention_class: int, chunk: bytes) -> tuple[bytes, bytes]:
    req = wo.WriteOutputReq(
        run=wo.WriteOutputReqRun(id=task_run_uuid, retention_class=retention_class),
        chunk=chunk,
    )
    return wo.encode_write_output(req)


def decode_write_output_reply(answered: bool, meta: bytes, values: bytes) -> WireRefusal | None:
    """`output.write` gives no outcome: the core answers nothing, and a refusal is recorded by the core. The refusal
    of an invalid chunk comes back: it is a defect of the body."""
    if not answered:
        return decode_refusal(meta)
    wo.decode_write_output_answer(meta, values)
    return None


# SAFETY: `value` is a user value of any type; `_encoded` refuses a value that cannot cross the wire before the call is built.
def build_attempt_publish_call(
    task_run_uuid: uuid.UUID, retention_class: int, published: PublishedValue[Any], value: object
) -> tuple[bytes, bytes] | InvalidCall:
    raw_val = _encoded(value, CallName.PUBLISH, 'value', declared=published._value_type)
    if isinstance(raw_val, InvalidCall):
        return raw_val
    req = wo.PublishFromAttemptReq(
        run=wo.PublishFromAttemptReqRun(id=task_run_uuid, retention_class=retention_class),
        name=published.name,
        value=raw_val,
    )
    return wo.encode_publish_from_attempt(req)


def decode_attempt_publish_reply(answered: bool, meta: bytes, values: bytes) -> WireRefusal | None:
    """`attempt.publish` gives no outcome: the core answers nothing, and a refusal is recorded by the core."""
    if not answered:
        return decode_refusal(meta)
    wo.decode_publish_from_attempt_answer(meta, values)
    return None


def build_attempt_read_published_call(
    task_run_uuid: uuid.UUID, retention_class: int, published: PublishedValue[Any]
) -> tuple[bytes, bytes]:
    req = wo.ReadPublishedFromAttemptReq(
        run=wo.ReadPublishedFromAttemptReqRun(id=task_run_uuid, retention_class=retention_class),
        name=published.name,
    )
    return wo.encode_read_published_from_attempt(req)


def decode_attempt_read_published_reply[V](
    answered: bool, meta: bytes, values: bytes, published: PublishedValue[V]
) -> AttemptPublishedReadOutcome[V]:
    if not answered:
        # SAFETY: the call's own decoder gives the narrow reason union of this call.
        return cast(
            'AttemptPublishedReadOutcome[V]',
            not_read(decode_refusal(meta), CallName.READ_PUBLISHED, lambda r: r),
        )
    ans = wo.decode_read_published_from_attempt_answer(meta, values)
    match ans:
        case wo.ReadPublishedFromAttemptAnsNotPublishedYet():
            return NotPublishedYet()
        case wo.ReadPublishedFromAttemptAnsPublished(value=value):
            stored = decode_bytes(value, published._value_type)
        case _:
            assert_never(ans)
    if isinstance(stored, Err):
        # SAFETY: the stored-value failure is `RUN_VALUE_UNREADABLE`, a deploy code of `PublishedReadDeploy`.
        return cast('AttemptPublishedReadOutcome[V]', value_unreadable(CallName.READ_PUBLISHED, stored.error))
    # SAFETY: the stored value decoded with the declared value type of `published`.
    return Published(cast('V', stored.value))
