"""Wire encoders and decoders for send, start, batch, rerun, signal, caller-tx, repeat, and attempt ops."""
# pyright: reportPrivateUsage=false

from __future__ import annotations

import json
import uuid
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any, Final, Literal, assert_never, cast

from perennial._catalog import wire_ops as wo
from perennial._outcomes import (
    AlreadyRerun,
    AlreadySent,
    AlreadyStarted,
    AttemptPublishedReadOutcome,
    BatchSent,
    BatchStarted,
    Err,
    Found,
    KeyConflict,
    KeyedBatchSent,
    KeyedBatchStarted,
    MaybeBatchSent,
    MaybeBatchStarted,
    MaybeKeyedBatchSent,
    MaybeKeyedBatchStarted,
    MaybeKeyedRerun,
    MaybeKeyedSent,
    MaybeKeyedSignaled,
    MaybeKeyedStarted,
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
from perennial._reasons import BatchItemRefused, CallName, PerennialDefect, InvalidCall, InvalidCallCode, MaybeReason, ReasonSubject
from perennial._runs import (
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
from perennial._class_markers import signal_match_key_rule_of, signal_name_of
from perennial._definitions import DatabaseStepTask, Retention, Task, _NotSetType
from perennial.core.codec import (
    decode_bytes,
    extract_signal_reply_type,
    is_never_type,
    )
from perennial.core.codec_failures import AboveStoredMaximum
from perennial.core.start_by import bounds_first_attempt_only
from perennial.core.text_refusal import key_refusal, text_refusal
from perennial.core.declared_members import encode_as_declared
from perennial.core.end_kind import run_end_kind_of
from perennial.core.outcome_map import (
    value_unreadable,
    RefsOf,
    RunIds,
    WriteVerb,
    failed_write,
    not_read,
)
from perennial.core.refusals import RepairedWrite, WireRefusal, decode_refusal
from perennial.core.run_limit_key import limit_key_field, limit_key_json
from perennial.core.telemetry import trace_of

if TYPE_CHECKING:
    from perennial._app import KeyedSendItem, KeyedStartItem, SendItem, StartItem
    from perennial._definitions import (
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
@dataclass(frozen=True, slots=True)
class _KeyOfEachInput:
    """A run limit keyed by a field of the input: each send or start carries the key of its own input."""

    run_limit: KeyedRunLimit


def _run_limit_form_of_any_input[W, C](
    run_limit: RunLimit | KeyedRunLimit | None,
    whole_cls: Callable[..., W],
    creating_cls: Callable[..., C],
    call: CallName,
) -> W | C | None | _KeyOfEachInput:
    """The wire form of a run limit that is the same for every input, or `_KeyOfEachInput` for a limit keyed by an input
    field. It reads the limit only, so a batch reads it once for all its items."""
    from perennial._definitions import RunLimit

    if run_limit is None:
        return None
    if isinstance(run_limit, RunLimit):
        return whole_cls(limit=run_limit._name)
    match run_limit._scope:
        case 'CREATING_RUN':
            return creating_cls(limit=run_limit._limit._name)
        case 'INPUT_FIELD':
            return _KeyOfEachInput(run_limit)
        case other:
            raise PerennialDefect(call.value, f'a keyed run limit has the scope {other!r}, which the wire does not name')


# SAFETY: `input_val` is the caller's input of any type; it goes unchanged to `limit_key_json`, which reads the key field of the limit from it.
def _run_limit_form_of_input[W, I, C](
    form: W | C | None | _KeyOfEachInput,
    input_val: object,
    field_cls: Callable[..., I],
    call: CallName,
    field: str,
) -> W | I | C | None | InvalidCall:
    """The wire form of the run limit of one input: `form` itself when it is the same for every input, else the form with
    the key of `input_val`, or the `InvalidCall` when that key cannot be encoded."""
    if not isinstance(form, _KeyOfEachInput):
        return form
    encoded_key = limit_key_json(form.run_limit, input_val, call.value)
    if isinstance(encoded_key, Err):
        return _input_invalid(call, field, encoded_key.error.message)
    return field_cls(
        limit=form.run_limit._limit._name,
        field=limit_key_field(form.run_limit, call.value),
        value=encoded_key.value,
    )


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
    form = _run_limit_form_of_any_input(run_limit, whole_cls, creating_cls, call)
    return _run_limit_form_of_input(form, input_val, field_cls, call, field)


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


# SAFETY: `deadline` is what an untyped caller gave, of any type; only a length or no value goes on.
def start_deadline(call: str, deadline: object) -> timedelta | None:
    """The length that a start gave as its deadline, or `None` when it gave none: the run then has the deadline of its
    version. Another value is a defect of the caller. `None` too: it could mean no deadline, which only a definition can
    say."""
    if isinstance(deadline, _NotSetType):
        return None
    if isinstance(deadline, timedelta):
        return deadline
    raise PerennialDefect(
        call, f'deadline is {deadline!r}; it is a timedelta, or leave it out for the deadline of the version'
    )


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
    from perennial._definitions import Graph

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
    raise PerennialDefect('wire.refusal', 'a key conflict of a task call named a workflow run')


def _as_workflow_run(run: TaskRunId | WorkflowRunId) -> WorkflowRunId:
    if isinstance(run, WorkflowRunId):
        return run
    raise PerennialDefect('wire.refusal', 'a key conflict of a workflow call named a task run')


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


def _core_fact_missing(call: str, what: str) -> PerennialDefect:
    """A defect for a fact that the v10 answer needs and the core does not give yet."""
    return PerennialDefect(call, f'core fact missing: {what}')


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


def _defect_of_a_replay_without_a_key(call: WriteVerb | CallName) -> PerennialDefect:
    """A defect for a call with no key that answered the run of an earlier call: the core does that only for a key."""
    return PerennialDefect(call.value, 'a call with no key answered the run of an earlier call')


def keyed_sent[R](run: R, *, replayed: bool) -> Sent[R] | AlreadySent[R]:
    """The answer of a keyed send: this call made `run`, or an earlier, equal send did. Pure."""
    return AlreadySent(run) if replayed else Sent(run)


def unkeyed_sent[R](run: R, *, replayed: bool) -> Sent[R]:
    """The answer of a send with no key, which always makes its run. Pure."""
    if replayed:
        raise _defect_of_a_replay_without_a_key(WriteVerb.SEND)
    return Sent(run)


def keyed_started[R](run: R, *, replayed: bool) -> Started[R] | AlreadyStarted[R]:
    """The answer of a keyed start: this call made `run`, or an earlier, equal start did. Pure."""
    return AlreadyStarted(run) if replayed else Started(run)


def unkeyed_started[R](run: R, *, replayed: bool) -> Started[R]:
    """The answer of a start with no key, which always makes its run. Pure."""
    if replayed:
        raise _defect_of_a_replay_without_a_key(WriteVerb.START)
    return Started(run)


def keyed_rerun[R](run: R, *, replayed: bool) -> Rerun[R] | AlreadyRerun[R]:
    """The answer of a keyed rerun: this call made `run`, or an earlier, equal rerun did. Pure."""
    return AlreadyRerun(run) if replayed else Rerun(run)


def unkeyed_rerun[R](run: R, *, replayed: bool) -> Rerun[R]:
    """The answer of a rerun with no key, which always makes its run. Pure."""
    if replayed:
        raise _defect_of_a_replay_without_a_key(WriteVerb.RERUN)
    return Rerun(run)


def send_replayed(
    item: wo.SendTaskAnsItem
    | wo.SendTaskBatchAnsItemsItem
    | wo.RepeatAnsRepairedSendTaskAnswerItem
    | wo.RepeatAnsRepairedSendTaskBatchAnswerItemsItem,
) -> bool:
    """Whether the key of a send named the run of an earlier, equal send. Pure."""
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
    """Whether the key of a start named the run of an earlier, equal start. Pure."""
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
    rl = encode_run_limit(
        _run_limit_to_send(task),
        input_val,
        wo.SendTaskReqItemRunLimitWhole,
        wo.SendTaskReqItemRunLimitInputField,
        wo.SendTaskReqItemRunLimitCreatingRun,
        CallName.SEND,
        'input',
    )
    if isinstance(rl, InvalidCall):
        return rl
    req = wo.SendTaskReq(
        task=wo.SendTaskReqTask(name=task.name),
        trace=trace_of(wo.SendTaskReqTrace),
        item=wo.SendTaskReqItem(
            input=plain_input,
            priority=priority,
            queue=queue.name if queue is not None else None,
            retention=_encode_opt_ret(retention, wo.SendTaskReqItemRetentionDays, wo.SendTaskReqItemRetentionForever),
            due=_encode_due(delay, wo.SendTaskReqItemDueNow, wo.SendTaskReqItemDueAt, wo.SendTaskReqItemDueAfter),
            deadline=_encode_task_deadline(start_by, wo.SendTaskReqItemDeadlineAt, wo.SendTaskReqItemDeadlineAfterDue),
            key=_encode_once(key, wo.SendTaskReqItemKey, wo.SendTaskReqItemKeyKeepWindow, wo.SendTaskReqItemKeyKeepForever),
            run_limit=rl,
        ),
    )
    return wo.encode_send_task(req)


def decode_send_task_reply(
    answered: bool, meta: bytes, values: bytes, task: Task[Any, Any, Any], *, keyed: bool
) -> Sent | AlreadySent | NotSent | MaybeSent | MaybeKeyedSent | KeyConflict[AnyTaskRunRef]:
    if not answered:
        # SAFETY: the call's own decoder gives the narrow reason union of this call.
        return cast('Sent | NotSent | MaybeSent | MaybeKeyedSent | KeyConflict[AnyTaskRunRef]', failed_write(
            decode_refusal(meta, lost_decoder=lambda raw: decode_repeat_task_send(raw, task, keyed=keyed)),
            WriteVerb.KEYED_SEND if keyed else WriteVerb.SEND,
            refs_of=_task_refs(task),
            conflict_ref_of=lambda run: task.ref(_as_task_run(run)),
            decoder=lambda r: r,
        ))

    item = wo.decode_send_task_answer(meta, values).item
    run = task.ref(TaskRunId._from_uuid(item.run))
    replayed = send_replayed(item)
    return keyed_sent(run, replayed=replayed) if keyed else unkeyed_sent(run, replayed=replayed)


def build_send_batch_call(task: SentTask, items: Sequence[SendItem[Any] | KeyedSendItem[Any]]) -> tuple[bytes, bytes] | BatchItemRefused:
    run_limit = _run_limit_to_send(task)
    # The form of the run limit, once for all items: an item adds only the key of its own input.
    limit_form = _run_limit_form_of_any_input(run_limit, wo.SendTaskBatchReqItemsItemRunLimitWhole, wo.SendTaskBatchReqItemsItemRunLimitCreatingRun, CallName.SEND_BATCH)
    wire_items: list[wo.SendTaskBatchReqItemsItem] = []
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
        rl = _run_limit_form_of_input(limit_form, it._input, wo.SendTaskBatchReqItemsItemRunLimitInputField, CallName.SEND_BATCH, 'input')
        if isinstance(rl, InvalidCall):
            return _refused_item(index, rl)
        wire_items.append(
            wo.SendTaskBatchReqItemsItem(
                input=plain_input,
                priority=it._priority,
                queue=it._queue.name if it._queue is not None else None,
                retention=_encode_opt_ret(it._retention, wo.SendTaskBatchReqItemsItemRetentionDays, wo.SendTaskBatchReqItemsItemRetentionForever),
                due=_encode_due(it._delay, wo.SendTaskBatchReqItemsItemDueNow, wo.SendTaskBatchReqItemsItemDueAt, wo.SendTaskBatchReqItemsItemDueAfter),
                deadline=_encode_task_deadline(it._start_by, wo.SendTaskBatchReqItemsItemDeadlineAt, wo.SendTaskBatchReqItemsItemDeadlineAfterDue),
                key=_encode_once(it._key, wo.SendTaskBatchReqItemsItemKey, wo.SendTaskBatchReqItemsItemKeyKeepWindow, wo.SendTaskBatchReqItemsItemKeyKeepForever),
                run_limit=rl,
            )
        )
    req = wo.SendTaskBatchReq(task=wo.SendTaskBatchReqTask(name=task.name), trace=trace_of(wo.SendTaskBatchReqTrace), items=wire_items)
    return wo.encode_send_task_batch(req)


def decode_send_batch_reply(
    answered: bool, meta: bytes, values: bytes, task: Task[Any, Any, Any], *, keyed: bool
) -> BatchSent | KeyedBatchSent | NotSent | MaybeBatchSent | MaybeKeyedBatchSent:
    if not answered:
        # SAFETY: the call's own decoder gives the narrow reason union of this call.
        return cast('BatchSent | NotSent | MaybeBatchSent | MaybeKeyedBatchSent', failed_write(
            decode_refusal(meta, lost_decoder=lambda raw: decode_repeat_task_batch(raw, task, keyed=keyed)),
            WriteVerb.KEYED_SEND_BATCH if keyed else WriteVerb.SEND_BATCH,
            refs_of=_task_refs(task),
            decoder=lambda r: r,
        ))

    items = [
        (task.ref(TaskRunId._from_uuid(it.run)), send_replayed(it))
        for it in wo.decode_send_task_batch_answer(meta, values).items
    ]
    if keyed:
        return KeyedBatchSent(tuple(keyed_sent(run, replayed=replayed) for run, replayed in items))
    return BatchSent(tuple(unkeyed_sent(run, replayed=replayed) for run, replayed in items))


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
    rl = encode_run_limit(
        workflow._run_limit,
        input_val,
        wo.StartWorkflowReqItemRunLimitWhole,
        wo.StartWorkflowReqItemRunLimitInputField,
        wo.StartWorkflowReqItemRunLimitCreatingRun,
        CallName.START,
        'input',
    )
    if isinstance(rl, InvalidCall):
        return rl
    req = wo.StartWorkflowReq(
        workflow=wo.StartWorkflowReqWorkflow(name=workflow.name, version=workflow.version, form=_form_of(workflow, wo.StartWorkflowReqWorkflowFormGraph, wo.StartWorkflowReqWorkflowFormDurableFunction)),
        trace=trace_of(wo.StartWorkflowReqTrace),
        item=wo.StartWorkflowReqItem(
            input=plain_input,
            priority=priority,
            retention=_encode_opt_ret(retention, wo.StartWorkflowReqItemRetentionDays, wo.StartWorkflowReqItemRetentionForever),
            due=_encode_due(delay, wo.StartWorkflowReqItemDueNow, wo.StartWorkflowReqItemDueAt, wo.StartWorkflowReqItemDueAfter),
            deadline=_encode_wf_deadline(deadline, wo.StartWorkflowReqItemDeadlineOfVersion, wo.StartWorkflowReqItemDeadlineAt, wo.StartWorkflowReqItemDeadlineAfterDue),
            key=_encode_once(key, wo.StartWorkflowReqItemKey, wo.StartWorkflowReqItemKeyKeepWindow, wo.StartWorkflowReqItemKeyKeepForever),
            run_limit=rl,
        ),
    )
    return wo.encode_start_workflow(req)


def decode_start_workflow_reply(
    answered: bool, meta: bytes, values: bytes, workflow: WorkflowDefinition, *, keyed: bool
) -> Started | AlreadyStarted | NotStarted | MaybeStarted | MaybeKeyedStarted | KeyConflict[AnyWorkflowRunRef]:
    if not answered:
        # SAFETY: the call's own decoder gives the narrow reason union of this call.
        return cast('Started | NotStarted | MaybeStarted | MaybeKeyedStarted | KeyConflict[AnyWorkflowRunRef]', failed_write(
            decode_refusal(meta, lost_decoder=lambda raw: decode_repeat_workflow_start(raw, workflow, keyed=keyed)),
            WriteVerb.KEYED_START if keyed else WriteVerb.START,
            refs_of=_workflow_refs(workflow),
            conflict_ref_of=lambda run: workflow.ref(_as_workflow_run(run)),
            decoder=lambda r: r,
        ))

    item = wo.decode_start_workflow_answer(meta, values).answer.item
    run = workflow.ref(WorkflowRunId._from_uuid(item.run))
    replayed = start_replayed(item)
    return keyed_started(run, replayed=replayed) if keyed else unkeyed_started(run, replayed=replayed)


def build_start_batch_call(workflow: WorkflowDefinition, items: Sequence[StartItem[Any] | KeyedStartItem[Any]]) -> tuple[bytes, bytes] | BatchItemRefused:
    # The form of the run limit, once for all items: an item adds only the key of its own input.
    limit_form = _run_limit_form_of_any_input(workflow._run_limit, wo.StartWorkflowBatchReqItemsItemRunLimitWhole, wo.StartWorkflowBatchReqItemsItemRunLimitCreatingRun, CallName.START_BATCH)
    wire_items: list[wo.StartWorkflowBatchReqItemsItem] = []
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
        rl = _run_limit_form_of_input(limit_form, it._input, wo.StartWorkflowBatchReqItemsItemRunLimitInputField, CallName.START_BATCH, 'input')
        if isinstance(rl, InvalidCall):
            return _refused_item(index, rl)
        wire_items.append(
            wo.StartWorkflowBatchReqItemsItem(
                input=plain_input,
                priority=it._priority,
                retention=_encode_opt_ret(it._retention, wo.StartWorkflowBatchReqItemsItemRetentionDays, wo.StartWorkflowBatchReqItemsItemRetentionForever),
                due=_encode_due(it._delay, wo.StartWorkflowBatchReqItemsItemDueNow, wo.StartWorkflowBatchReqItemsItemDueAt, wo.StartWorkflowBatchReqItemsItemDueAfter),
                deadline=_encode_wf_deadline(it._deadline, wo.StartWorkflowBatchReqItemsItemDeadlineOfVersion, wo.StartWorkflowBatchReqItemsItemDeadlineAt, wo.StartWorkflowBatchReqItemsItemDeadlineAfterDue),
                key=_encode_once(it._key, wo.StartWorkflowBatchReqItemsItemKey, wo.StartWorkflowBatchReqItemsItemKeyKeepWindow, wo.StartWorkflowBatchReqItemsItemKeyKeepForever),
                run_limit=rl,
            )
        )
    req = wo.StartWorkflowBatchReq(
        workflow=wo.StartWorkflowBatchReqWorkflow(name=workflow.name, version=workflow.version, form=_form_of(workflow, wo.StartWorkflowBatchReqWorkflowFormGraph, wo.StartWorkflowBatchReqWorkflowFormDurableFunction)),
        trace=trace_of(wo.StartWorkflowBatchReqTrace),
        items=wire_items,
    )
    return wo.encode_start_workflow_batch(req)


def decode_start_batch_reply(
    answered: bool, meta: bytes, values: bytes, workflow: WorkflowDefinition, *, keyed: bool
) -> BatchStarted | KeyedBatchStarted | NotStarted | MaybeBatchStarted | MaybeKeyedBatchStarted:
    if not answered:
        # SAFETY: the call's own decoder gives the narrow reason union of this call.
        return cast('BatchStarted | NotStarted | MaybeBatchStarted | MaybeKeyedBatchStarted', failed_write(
            decode_refusal(meta, lost_decoder=lambda raw: decode_repeat_wf_batch(raw, workflow, keyed=keyed)),
            WriteVerb.KEYED_START_BATCH if keyed else WriteVerb.START_BATCH,
            refs_of=_workflow_refs(workflow),
            decoder=lambda r: r,
        ))

    items = [
        (workflow.ref(WorkflowRunId._from_uuid(it.run)), start_replayed(it))
        for it in wo.decode_start_workflow_batch_answer(meta, values).answer.items
    ]
    if keyed:
        return KeyedBatchStarted(tuple(keyed_started(run, replayed=replayed) for run, replayed in items))
    return BatchStarted(tuple(unkeyed_started(run, replayed=replayed) for run, replayed in items))


def build_signal_call(
    run: AnyWorkflowRunRef,
    payload: Signal[Any],
    *,
    match_key: str | None,
    dedup_key: str | None,
) -> tuple[bytes, bytes] | InvalidCall:
    sig_name = signal_name_of(type(payload))
    if sig_name is None:
        return _input_invalid(CallName.SIGNAL, 'payload', 'signal payload is not decorated with @perennial.signal', InvalidCallCode.SIGNAL_NOT_DECLARED)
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
    *,
    keyed: bool,
) -> Signaled | NotSignaled | MaybeSignaled | MaybeKeyedSignaled:
    reply_tp = extract_signal_reply_type(type(payload))
    if not answered:
        refusal = decode_refusal(meta, lost_decoder=lambda raw: decode_repeat_signal(raw, run.id, reply_tp))
        # SAFETY: the call's own decoder gives the narrow reason union of this call.
        return cast('Signaled | NotSignaled | MaybeSignaled | MaybeKeyedSignaled', failed_write(
            refusal, WriteVerb.KEYED_SIGNAL if keyed else WriteVerb.SIGNAL, decoder=lambda r: r
        ))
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
        return _input_invalid(CallName.SIGNAL_OR_START, 'payload', 'signal payload is not decorated with @perennial.signal', InvalidCallCode.SIGNAL_NOT_DECLARED)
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
) -> SignaledOpenRun | StartedWithSignal | NotSignaledOrStarted | MaybeSignaledOrStarted:
    reply_tp = extract_signal_reply_type(type(payload))
    if not answered:
        # SAFETY: the call's own decoder gives the narrow reason union of this call.
        return cast('SignaledOpenRun | StartedWithSignal | NotSignaledOrStarted | MaybeSignaledOrStarted', failed_write(
            decode_refusal(meta, lost_decoder=lambda raw: decode_repeat_sos(raw, workflow.ref, reply_tp)),
            WriteVerb.SIGNAL_OR_START,
            refs_of=_workflow_refs(workflow),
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
    """Whether the key of a rerun named the run of an earlier, equal rerun. A repeat of a committed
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
    *,
    keyed: bool,
) -> Rerun | AlreadyRerun | NotRerun | MaybeRerun | MaybeKeyedRerun | KeyConflict[AnyRunRef]:
    def rerun_of(run: AnyRunRef, replayed: bool) -> Rerun | AlreadyRerun:
        return keyed_rerun(run, replayed=replayed) if keyed else unkeyed_rerun(run, replayed=replayed)

    def refs_of(ids: RunIds) -> tuple[AnyRunRef, ...]:
        if isinstance(source, TaskRunRef):
            return tuple(_ref_for_rerun_task(source, i._uuid) for i in ids if isinstance(i, TaskRunId))
        return tuple(_ref_for_rerun_wf(source, i._uuid) for i in ids if isinstance(i, WorkflowRunId))

    def conflict_ref_of(run: TaskRunId | WorkflowRunId) -> AnyRunRef:
        return _ref_for_rerun_task(source, run._uuid) if isinstance(source, TaskRunRef) else _ref_for_rerun_wf(source, run._uuid)

    if isinstance(source, TaskRunRef):
        if not answered:
            # SAFETY: the call's own decoder gives the narrow reason union of this call.
            return cast('Rerun | NotRerun | MaybeRerun | MaybeKeyedRerun | KeyConflict[AnyRunRef]', failed_write(
                decode_refusal(meta, lost_decoder=lambda raw: decode_repeat_task_rerun(raw, source, keyed=keyed)),
                WriteVerb.KEYED_RERUN if keyed else WriteVerb.RERUN,
                refs_of=refs_of,
                conflict_ref_of=conflict_ref_of,
                decoder=lambda r: r,
            ))

        ans = wo.decode_rerun_task_run_answer(meta, values)
        return rerun_of(_ref_for_rerun_task(source, ans.run), rerun_replayed(ans))
    if not answered:
        # SAFETY: the call's own decoder gives the narrow reason union of this call.
        return cast('Rerun | NotRerun | MaybeRerun | MaybeKeyedRerun | KeyConflict[AnyRunRef]', failed_write(
            decode_refusal(meta, lost_decoder=lambda raw: decode_repeat_wf_rerun(raw, source, keyed=keyed)),
            WriteVerb.KEYED_RERUN if keyed else WriteVerb.RERUN,
            refs_of=refs_of,
            conflict_ref_of=conflict_ref_of,
            decoder=lambda r: r,
        ))

    wf_ans = wo.decode_rerun_workflow_run_answer(meta, values).answer
    return rerun_of(_ref_for_rerun_wf(source, wf_ans.run), rerun_replayed(wf_ans))


def build_run_for_key_call(
    definition: Task[Any, Any, Any] | WorkflowDefinition, key: str
) -> tuple[bytes, bytes] | InvalidCall:
    from perennial._definitions import Task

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
    from perennial._definitions import Task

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


def _encode_db[H, A](database: str | None, perennial_cls: type[H], app_cls: Callable[..., A]) -> H | A:
    if database is None:
        return perennial_cls()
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
        database=_encode_db(database, wo.SendTaskInCallerReqDatabaseEngine, wo.SendTaskInCallerReqDatabaseApp),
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
    # The form of the run limit, once for all items: an item adds only the key of its own input.
    limit_form = _run_limit_form_of_any_input(run_limit, wo.SendTaskBatchInCallerReqCallItemsItemRunLimitWhole, wo.SendTaskBatchInCallerReqCallItemsItemRunLimitCreatingRun, CallName.SEND_BATCH)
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
        rl = _run_limit_form_of_input(limit_form, it._input, wo.SendTaskBatchInCallerReqCallItemsItemRunLimitInputField, CallName.SEND_BATCH, 'input')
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
        database=_encode_db(database, wo.SendTaskBatchInCallerReqDatabaseEngine, wo.SendTaskBatchInCallerReqDatabaseApp),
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
        database=_encode_db(database, wo.StartWorkflowInCallerReqDatabaseEngine, wo.StartWorkflowInCallerReqDatabaseApp),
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
    # The form of the run limit, once for all items: an item adds only the key of its own input.
    limit_form = _run_limit_form_of_any_input(workflow._run_limit, wo.StartWorkflowBatchInCallerReqCallItemsItemRunLimitWhole, wo.StartWorkflowBatchInCallerReqCallItemsItemRunLimitCreatingRun, CallName.START_BATCH)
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
        rl = _run_limit_form_of_input(limit_form, it._input, wo.StartWorkflowBatchInCallerReqCallItemsItemRunLimitInputField, CallName.START_BATCH, 'input')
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
        database=_encode_db(database, wo.StartWorkflowBatchInCallerReqDatabaseEngine, wo.StartWorkflowBatchInCallerReqDatabaseApp),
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
        return _input_invalid(CallName.SIGNAL, 'payload', 'signal payload is not decorated with @perennial.signal', InvalidCallCode.SIGNAL_NOT_DECLARED)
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
        database=_encode_db(database, wo.SignalWorkflowInCallerReqDatabaseEngine, wo.SignalWorkflowInCallerReqDatabaseApp),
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
        return _input_invalid(CallName.SIGNAL_OR_START, 'payload', 'signal payload is not decorated with @perennial.signal', InvalidCallCode.SIGNAL_NOT_DECLARED)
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
        database=_encode_db(database, wo.SignalOrStartWorkflowInCallerReqDatabaseEngine, wo.SignalOrStartWorkflowInCallerReqDatabaseApp),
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
            database=_encode_db(database, wo.RerunTaskRunInCallerReqDatabaseEngine, wo.RerunTaskRunInCallerReqDatabaseApp),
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
        database=_encode_db(database, wo.RerunWorkflowRunInCallerReqDatabaseEngine, wo.RerunWorkflowRunInCallerReqDatabaseApp),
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
def repaired_of_other_call(lost: str, raw: object) -> PerennialDefect:
    """A defect for the repaired answer of a repeat that is not the answer of the `lost` call."""
    # SAFETY: the core answers a repeat with a member of `wo.RepeatAnsRepaired`.
    repaired = _call_of_repaired(cast('wo.RepeatAnsRepaired', raw))
    return PerennialDefect('repeat', f'the repeat of a lost {lost} got the answer of a {repaired} ({type(raw).__name__})')


# SAFETY: `raw` is the `repaired` answer of the core for a repeat; the `isinstance` check below refuses every class but the repaired answer of a lost send.
def decode_repeat_task_send(raw: object, task: Task[Any, Any, Any], *, keyed: bool) -> Sent[Any] | AlreadySent[Any]:
    if not isinstance(raw, wo.RepeatAnsRepairedSendTask):
        raise repaired_of_other_call('send', raw)
    item = raw.answer.item
    run, replayed = task.ref(TaskRunId._from_uuid(item.run)), send_replayed(item)
    return keyed_sent(run, replayed=replayed) if keyed else unkeyed_sent(run, replayed=replayed)


# SAFETY: `raw` is the `repaired` answer of the core for a repeat; the `isinstance` check below refuses every class but the repaired answer of a lost start.
def decode_repeat_workflow_start(
    raw: object, workflow: WorkflowDefinition, *, keyed: bool
) -> Started[Any] | AlreadyStarted[Any]:
    if not isinstance(raw, wo.RepeatAnsRepairedStartWorkflow):
        raise repaired_of_other_call('start', raw)
    item = raw.answer.answer.item
    run, replayed = workflow.ref(WorkflowRunId._from_uuid(item.run)), start_replayed(item)
    return keyed_started(run, replayed=replayed) if keyed else unkeyed_started(run, replayed=replayed)


# SAFETY: `raw` is the `repaired` answer of the core for a repeat; the `isinstance` check below refuses every class but the repaired answer of a lost send_batch.
def decode_repeat_task_batch(
    raw: object, task: Task[Any, Any, Any], *, keyed: bool
) -> BatchSent[Any] | KeyedBatchSent[Any]:
    if not isinstance(raw, wo.RepeatAnsRepairedSendTaskBatch):
        raise repaired_of_other_call('send_batch', raw)
    items = [(task.ref(TaskRunId._from_uuid(it.run)), send_replayed(it)) for it in raw.answer.items]
    if keyed:
        return KeyedBatchSent(tuple(keyed_sent(run, replayed=replayed) for run, replayed in items))
    return BatchSent(tuple(unkeyed_sent(run, replayed=replayed) for run, replayed in items))


# SAFETY: `raw` is the `repaired` answer of the core for a repeat; the `isinstance` check below refuses every class but the repaired answer of a lost start_batch.
def decode_repeat_wf_batch(
    raw: object, wf: WorkflowDefinition, *, keyed: bool
) -> BatchStarted[Any] | KeyedBatchStarted[Any]:
    if not isinstance(raw, wo.RepeatAnsRepairedStartWorkflowBatch):
        raise repaired_of_other_call('start_batch', raw)
    items = [(wf.ref(WorkflowRunId._from_uuid(it.run)), start_replayed(it)) for it in raw.answer.answer.items]
    if keyed:
        return KeyedBatchStarted(tuple(keyed_started(run, replayed=replayed) for run, replayed in items))
    return BatchStarted(tuple(unkeyed_started(run, replayed=replayed) for run, replayed in items))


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
def decode_repeat_task_rerun(
    raw: object, src: TaskRunRef[Any, Any, Any], *, keyed: bool
) -> Rerun[Any] | AlreadyRerun[Any]:
    if not isinstance(raw, wo.RepeatAnsRepairedRerunTaskRun):
        raise repaired_of_other_call('rerun of a task run', raw)
    run, replayed = _ref_for_rerun_task(src, raw.answer.run), rerun_replayed(raw.answer)
    return keyed_rerun(run, replayed=replayed) if keyed else unkeyed_rerun(run, replayed=replayed)


# SAFETY: `raw` is the `repaired` answer of the core for a repeat; the `isinstance` check below refuses every class but the repaired answer of a lost rerun of a workflow run.
def decode_repeat_wf_rerun(
    raw: object, src: AnyWorkflowRunRef, *, keyed: bool
) -> Rerun[Any] | AlreadyRerun[Any]:
    if not isinstance(raw, wo.RepeatAnsRepairedRerunWorkflowRun):
        raise repaired_of_other_call('rerun of a workflow run', raw)
    run, replayed = _ref_for_rerun_wf(src, raw.answer.answer.run), rerun_replayed(raw.answer.answer)
    return keyed_rerun(run, replayed=replayed) if keyed else unkeyed_rerun(run, replayed=replayed)


type LostWrite = (
    MaybeSent[AnyTaskRunRef, MaybeReason]
    | MaybeKeyedSent[AnyTaskRunRef, MaybeReason]
    | MaybeBatchSent[AnyTaskRunRef, MaybeReason]
    | MaybeKeyedBatchSent[AnyTaskRunRef, MaybeReason]
    | MaybeStarted[AnyWorkflowRunRef, MaybeReason]
    | MaybeKeyedStarted[AnyWorkflowRunRef, MaybeReason]
    | MaybeBatchStarted[AnyWorkflowRunRef, MaybeReason]
    | MaybeKeyedBatchStarted[AnyWorkflowRunRef, MaybeReason]
    | MaybeSignaled[SignalSent, MaybeReason]
    | MaybeKeyedSignaled[SignalSent, MaybeReason]
    | MaybeSignaledOrStarted[AnyWorkflowRunRef, SignalSent, MaybeReason]
    | MaybeRerun[AnyRunRef, MaybeReason]
    | MaybeKeyedRerun[AnyRunRef, MaybeReason]
)
type RepeatReply = (
    RepairedWrite
    | KeyConflict
    | NotSent
    | NotStarted
    | NotSignaled
    | NotSignaledOrStarted
    | NotRerun
    | MaybeSent
    | MaybeKeyedSent
    | MaybeBatchSent
    | MaybeKeyedBatchSent
    | MaybeStarted
    | MaybeKeyedStarted
    | MaybeBatchStarted
    | MaybeKeyedBatchStarted
    | MaybeSignaled
    | MaybeKeyedSignaled
    | MaybeSignaledOrStarted
    | MaybeRerun
    | MaybeKeyedRerun
)


def _runs_of_lost_write(maybe: LostWrite) -> tuple[AnyRunRef, ...]:
    """The typed refs of the runs that the lost write would have made (none for a signal)."""
    match maybe:
        case (
            MaybeSent()
            | MaybeStarted()
            | MaybeSignaledOrStarted()
            | MaybeRerun()
            | MaybeKeyedSent()
            | MaybeKeyedStarted()
            | MaybeKeyedRerun()
        ):
            return (maybe.run,)
        case MaybeBatchSent() | MaybeBatchStarted() | MaybeKeyedBatchSent() | MaybeKeyedBatchStarted():
            return tuple(maybe.runs)
        case MaybeSignaled() | MaybeKeyedSignaled():
            return ()


def _conflict_refs_of(maybe: LostWrite) -> Callable[[TaskRunId | WorkflowRunId], AnyRunRef] | None:
    """Makes the ref of the run of a key conflict: a key names runs of one definition, that of the lost write. Only a
    keyed write of one run can meet a key conflict; for each other write it is a defect."""
    match maybe:
        case MaybeKeyedSent() | MaybeKeyedStarted() | MaybeKeyedRerun():
            named = maybe.run
        case (
            MaybeSent()
            | MaybeBatchSent()
            | MaybeKeyedBatchSent()
            | MaybeStarted()
            | MaybeBatchStarted()
            | MaybeKeyedBatchStarted()
            | MaybeSignaled()
            | MaybeKeyedSignaled()
            | MaybeSignaledOrStarted()
            | MaybeRerun()
        ):
            return None
    if isinstance(named, TaskRunRef):
        return lambda run: _ref_for_rerun_task(named, _as_task_run(run)._uuid)
    return lambda run: _ref_for_rerun_wf(named, _as_workflow_run(run)._uuid)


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
