"""Reading back stored lost calls (`to_text()` forms) and held calls.

The core gives, from the text of a lost call, the subtag, the run ids and the definition of the runs (`lost_call_runs`):
a task name, or a workflow name, version and form. A ref read back from a text carries that definition.
"""
# pyright: reportPrivateUsage=false

from __future__ import annotations

import typing
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Literal, assert_never, cast

import perennial._core as _core
from perennial._catalog import wire_ops as wo
from perennial._outcomes import (
    AlreadyRerun,
    AlreadySent,
    AlreadyStarted,
    BatchSent,
    BatchStarted,
    Err,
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
    Ok,
    Rerun,
    Sent,
    Signaled,
    SignaledOpenRun,
    Started,
    StartedWithSignal,
)
from perennial._reasons import (
    CallName,
    PerennialDefect,
    InvalidCall,
    InvalidCallCode,
    LostReply,
    ReasonSubject,
    ReplyLost,
    RetryCondition,
)
from perennial._runs import (
    AnyTaskRunRef,
    AnyWorkflowRunRef,
    DurableRunRef,
    GraphRunRef,
    TaskRunId,
    TaskRunRef,
    WorkflowRunId,
)
from perennial.core.text_refusal import refused_stored_text, stored_text_refusal
from perennial.core.wire_sends import (
    LostWrite,
    decode_repeat_signal,
    decode_repeat_sos,
    decode_repeat_task_send,
    decode_repeat_workflow_start,
    keyed_rerun,
    keyed_sent,
    keyed_started,
    repaired_of_other_call,
    rerun_replayed,
    send_replayed,
    start_replayed,
    unkeyed_rerun,
    unkeyed_sent,
    unkeyed_started,
)

if TYPE_CHECKING:
    from perennial._codes import ParseInvalid, ParseLostInvalid
    from perennial._definitions import AnyTask, AnyWorkflow, Task, WorkflowDefinition

type _LostRuns = _core.LostTaskRuns | _core.LostWorkflowRuns | _core.LostSignalRuns


def _another_kind(detail: str) -> InvalidCall[Literal[InvalidCallCode.TEXT_OF_ANOTHER_KIND]]:
    """The text is of a lost call that the parse call does not read."""
    return refused_stored_text(InvalidCallCode.TEXT_OF_ANOTHER_KIND, detail)


def _another_definition(detail: str) -> InvalidCall[Literal[InvalidCallCode.TEXT_OF_ANOTHER_DEFINITION]]:
    """The text is of the right call, for another task or workflow than the parse call names."""
    return refused_stored_text(InvalidCallCode.TEXT_OF_ANOTHER_DEFINITION, detail)


def _lost_reply(call: CallName, *, keyed: bool) -> LostReply[Any]:
    return LostReply(
        retry=RetryCondition.SAME_CALL_AGAIN if keyed else RetryCondition.ONLY_AS_REPEAT,
        why=ReplyLost(),
        subject=ReasonSubject(call=call, target=None),
        detail='the reply of the call was lost; its stored text was read back',
    )


@dataclass(frozen=True, slots=True)
class _LostCallFacts:
    """What the text of a lost call says: its call, whether that call had a key, and the runs that it names."""

    subtag: _core.LostCallName
    keyed: bool
    runs: _LostRuns


def _read_text(text: str) -> _LostCallFacts | InvalidCall[ParseInvalid]:
    """The facts of the lost call of `text`, or the refusal of the text."""
    try:
        subtag = _core.lost_call_subtag(text)
        key = _core.lost_call_key(text)
        runs = _core.lost_call_runs(text)
    except ValueError as err:
        return stored_text_refusal(err)
    return _LostCallFacts(subtag, key == 'KEYED', runs)


def _read_text_of(text: str, wanted: _core.LostCallName, *, keyed: bool) -> _LostCallFacts | InvalidCall[ParseInvalid]:
    """The facts of the lost call of `text`, which is a `wanted` call with a key (`keyed`) or with none."""
    read = _read_text(text)
    if isinstance(read, InvalidCall):
        return read
    if read.subtag != wanted:
        return _another_kind(f'expected {wanted} lost call, got {read.subtag}')
    if read.keyed != keyed:
        found = 'a key: a parse_lost_keyed_... call reads it' if read.keyed else 'no key: a parse_lost_... call reads it'
        return _another_kind(f'the text is of a {wanted} call with {found}')
    return read


def _task_ref(run: uuid.UUID, task_name: str) -> TaskRunRef[Any, Any, Any]:
    return TaskRunRef(TaskRunId._from_uuid(run), task_name, None)


def _workflow_ref(run: uuid.UUID, runs: _core.LostWorkflowRuns) -> DurableRunRef[Any, Any, Any] | GraphRunRef[Any, Any]:
    run_id = WorkflowRunId._from_uuid(run)
    form = runs['form']
    match form:
        case 'GRAPH':
            return GraphRunRef(run_id, runs['workflow_name'], runs['version'], None)
        case 'DURABLE_FUNCTION':
            return DurableRunRef(run_id, runs['workflow_name'], runs['version'], None)
        case _:
            raise PerennialDefect(
                'lost_call_runs',
                f'the core named the workflow form {form!r}, which is neither GRAPH nor DURABLE_FUNCTION',
            )


def _task_runs(runs: _LostRuns, subtag: _core.LostTaskCallName) -> _core.LostTaskRuns:
    if runs['kind'] != 'TASK':
        raise PerennialDefect('lost_call_runs', f'the {subtag} text names {runs["kind"]} runs, not task runs')
    return runs


def _workflow_runs(
    runs: _LostRuns, subtag: _core.LostWorkflowCallName | Literal['SIGNAL_OR_START']
) -> _core.LostWorkflowRuns:
    if runs['kind'] != 'WORKFLOW':
        raise PerennialDefect('lost_call_runs', f'the {subtag} text names {runs["kind"]} runs, not workflow runs')
    return runs


def _signaled_run(runs: _LostRuns) -> uuid.UUID:
    """The run that a lost signal named."""
    if runs['kind'] != 'SIGNAL_TARGET':
        raise PerennialDefect('lost_call_runs', f'the SIGNAL text names {runs["kind"]} runs, not the run that the signal named')
    return runs['runs'][0]


def encoded_send_decoder(
    task_name: str, *, keyed: bool = False
) -> Callable[[object], Sent[AnyTaskRunRef] | AlreadySent[AnyTaskRunRef]]:
    # SAFETY: `raw` is the `repaired` answer of the core for a repeat, of any class of its catalog; the `isinstance` check refuses every class but the answer of the lost call.
    def decode(raw: object) -> Sent[AnyTaskRunRef] | AlreadySent[AnyTaskRunRef]:
        if not isinstance(raw, wo.RepeatAnsRepairedSendTask):
            raise repaired_of_other_call('send', raw)
        item = raw.answer.item
        run, replayed = _task_ref(item.run, task_name), send_replayed(item)
        return keyed_sent(run, replayed=replayed) if keyed else unkeyed_sent(run, replayed=replayed)

    return decode


def encoded_send_batch_decoder(
    task_name: str, *, keyed: bool = False
) -> Callable[[object], BatchSent[AnyTaskRunRef] | KeyedBatchSent[AnyTaskRunRef]]:
    # SAFETY: `raw` is the `repaired` answer of the core for a repeat, of any class of its catalog; the `isinstance` check refuses every class but the answer of the lost call.
    def decode(raw: object) -> BatchSent[AnyTaskRunRef] | KeyedBatchSent[AnyTaskRunRef]:
        if not isinstance(raw, wo.RepeatAnsRepairedSendTaskBatch):
            raise repaired_of_other_call('send_batch', raw)
        if keyed:
            return KeyedBatchSent(
                tuple(keyed_sent(_task_ref(item.run, task_name), replayed=send_replayed(item)) for item in raw.answer.items)
            )
        return BatchSent(
            tuple(unkeyed_sent(_task_ref(item.run, task_name), replayed=send_replayed(item)) for item in raw.answer.items)
        )

    return decode


def encoded_task_rerun_decoder(
    task_name: str, *, keyed: bool = False
) -> Callable[[object], Rerun[AnyTaskRunRef] | AlreadyRerun[AnyTaskRunRef]]:
    # SAFETY: `raw` is the `repaired` answer of the core for a repeat, of any class of its catalog; the `isinstance` check refuses every class but the answer of the lost call.
    def decode(raw: object) -> Rerun[AnyTaskRunRef] | AlreadyRerun[AnyTaskRunRef]:
        if not isinstance(raw, wo.RepeatAnsRepairedRerunTaskRun):
            raise repaired_of_other_call('rerun of a task run', raw)
        run, replayed = _task_ref(raw.answer.run, task_name), rerun_replayed(raw.answer)
        return keyed_rerun(run, replayed=replayed) if keyed else unkeyed_rerun(run, replayed=replayed)

    return decode


def encoded_start_decoder(
    runs: _core.LostWorkflowRuns, *, keyed: bool = False
) -> Callable[[object], Started[AnyWorkflowRunRef] | AlreadyStarted[AnyWorkflowRunRef]]:
    # SAFETY: `raw` is the `repaired` answer of the core for a repeat, of any class of its catalog; the `isinstance` check refuses every class but the answer of the lost call.
    def decode(raw: object) -> Started[AnyWorkflowRunRef] | AlreadyStarted[AnyWorkflowRunRef]:
        if not isinstance(raw, wo.RepeatAnsRepairedStartWorkflow):
            raise repaired_of_other_call('start', raw)
        item = raw.answer.answer.item
        run, replayed = _workflow_ref(item.run, runs), start_replayed(item)
        return keyed_started(run, replayed=replayed) if keyed else unkeyed_started(run, replayed=replayed)

    return decode


def encoded_start_batch_decoder(
    runs: _core.LostWorkflowRuns, *, keyed: bool = False
) -> Callable[[object], BatchStarted[AnyWorkflowRunRef] | KeyedBatchStarted[AnyWorkflowRunRef]]:
    # SAFETY: `raw` is the `repaired` answer of the core for a repeat, of any class of its catalog; the `isinstance` check refuses every class but the answer of the lost call.
    def decode(raw: object) -> BatchStarted[AnyWorkflowRunRef] | KeyedBatchStarted[AnyWorkflowRunRef]:
        if not isinstance(raw, wo.RepeatAnsRepairedStartWorkflowBatch):
            raise repaired_of_other_call('start_batch', raw)
        if keyed:
            return KeyedBatchStarted(
                tuple(
                    keyed_started(_workflow_ref(item.run, runs), replayed=start_replayed(item))
                    for item in raw.answer.answer.items
                )
            )
        return BatchStarted(
            tuple(
                unkeyed_started(_workflow_ref(item.run, runs), replayed=start_replayed(item))
                for item in raw.answer.answer.items
            )
        )

    return decode


def encoded_workflow_rerun_decoder(
    runs: _core.LostWorkflowRuns, *, keyed: bool = False
) -> Callable[[object], Rerun[AnyWorkflowRunRef] | AlreadyRerun[AnyWorkflowRunRef]]:
    # SAFETY: `raw` is the `repaired` answer of the core for a repeat, of any class of its catalog; the `isinstance` check refuses every class but the answer of the lost call.
    def decode(raw: object) -> Rerun[AnyWorkflowRunRef] | AlreadyRerun[AnyWorkflowRunRef]:
        if not isinstance(raw, wo.RepeatAnsRepairedRerunWorkflowRun):
            raise repaired_of_other_call('rerun of a workflow run', raw)
        answer = raw.answer.answer
        run, replayed = _workflow_ref(answer.run, runs), rerun_replayed(answer)
        return keyed_rerun(run, replayed=replayed) if keyed else unkeyed_rerun(run, replayed=replayed)

    return decode


def _signal_decoder(run: uuid.UUID) -> Callable[[object], Signaled]:
    # SAFETY: `raw` is the `repaired` answer of the core for a repeat, of any class of its catalog; `decode_repeat_signal` refuses every class but the repaired answer of a lost signal.
    def decode(raw: object) -> Signaled:
        return decode_repeat_signal(raw, WorkflowRunId._from_uuid(run), typing.Never)

    return decode


def _maybe_of_signal_or_start_text(text: str, runs: _core.LostWorkflowRuns) -> LostWrite:
    # SAFETY: `raw` is the `repaired` answer of the core for a repeat, of any class of its catalog; `decode_repeat_sos` refuses every class but the repaired answer of a lost signal_or_start.
    def decode(raw: object) -> SignaledOpenRun | StartedWithSignal:
        return decode_repeat_sos(raw, lambda run: _workflow_ref(run._uuid, runs), typing.Never)

    return MaybeSignaledOrStarted(
        _lost_reply(CallName.SIGNAL_OR_START, keyed=False), _workflow_ref(runs['runs'][0], runs), text, decode
    )


def _maybe_of_task_text(text: str, subtag: _core.LostTaskCallName, runs: _core.LostTaskRuns, *, keyed: bool) -> LostWrite:
    name = runs['task_name']
    refs = tuple(_task_ref(run, name) for run in runs['runs'])
    match subtag:
        case 'TASK_SEND':
            return (MaybeKeyedSent if keyed else MaybeSent)(
                _lost_reply(CallName.SEND, keyed=keyed), refs[0], text, encoded_send_decoder(name, keyed=keyed)
            )
        case 'TASK_SEND_BATCH':
            return (MaybeKeyedBatchSent if keyed else MaybeBatchSent)(
                _lost_reply(CallName.SEND_BATCH, keyed=keyed), refs, text, encoded_send_batch_decoder(name, keyed=keyed)
            )
        case 'TASK_RERUN':
            return (MaybeKeyedRerun if keyed else MaybeRerun)(
                _lost_reply(CallName.RERUN, keyed=keyed), refs[0], text, encoded_task_rerun_decoder(name, keyed=keyed)
            )
        case _:
            assert_never(subtag)


def _maybe_of_workflow_text(text: str, subtag: _core.LostWorkflowCallName, runs: _core.LostWorkflowRuns, *, keyed: bool) -> LostWrite:
    refs = tuple(_workflow_ref(run, runs) for run in runs['runs'])
    match subtag:
        case 'WORKFLOW_START':
            return (MaybeKeyedStarted if keyed else MaybeStarted)(
                _lost_reply(CallName.START, keyed=keyed), refs[0], text, encoded_start_decoder(runs, keyed=keyed)
            )
        case 'WORKFLOW_START_BATCH':
            return (MaybeKeyedBatchStarted if keyed else MaybeBatchStarted)(
                _lost_reply(CallName.START_BATCH, keyed=keyed), refs, text, encoded_start_batch_decoder(runs, keyed=keyed)
            )
        case 'WORKFLOW_RERUN':
            return (MaybeKeyedRerun if keyed else MaybeRerun)(
                _lost_reply(CallName.RERUN, keyed=keyed), refs[0], text, encoded_workflow_rerun_decoder(runs, keyed=keyed)
            )
        case _:
            assert_never(subtag)


def parse_lost_call_text(text: str) -> Ok[Any] | Err[InvalidCall[ParseInvalid]]:
    """`parse_lost_call`: the `Maybe...` outcome of any lost write that `app.repeat` takes."""
    read = _read_text(text)
    if isinstance(read, InvalidCall):
        return Err(read)
    subtag, keyed, runs = read.subtag, read.keyed, read.runs
    match subtag:
        case 'TASK_SEND' | 'TASK_SEND_BATCH' | 'TASK_RERUN':
            return Ok(_maybe_of_task_text(text, subtag, _task_runs(runs, subtag), keyed=keyed))
        case 'WORKFLOW_START' | 'WORKFLOW_START_BATCH' | 'WORKFLOW_RERUN':
            return Ok(_maybe_of_workflow_text(text, subtag, _workflow_runs(runs, subtag), keyed=keyed))
        case 'SIGNAL':
            return Ok((MaybeKeyedSignaled if keyed else MaybeSignaled)(_lost_reply(CallName.SIGNAL, keyed=keyed), text, _signal_decoder(_signaled_run(runs))))
        case 'SIGNAL_OR_START':
            if keyed:
                return Err(
                    _another_kind(
                        'the text is of a SIGNAL_OR_START call with a dedup key: the same call again repairs it'
                    )
                )
            return Ok(_maybe_of_signal_or_start_text(text, _workflow_runs(runs, subtag)))
        case _:
            assert_never(subtag)


def parse_lost_send_text(task: AnyTask, text: str, *, keyed: bool) -> Ok[Any] | Err[InvalidCall[ParseLostInvalid]]:
    """`task.parse_lost_send`: the `MaybeSent` of a send of `task` with no key. `keyed`: `task.parse_lost_keyed_send`, the
    `MaybeKeyedSent` of a send with a key."""
    from perennial._definitions import Task as TaskDefinition

    if not isinstance(task, TaskDefinition):
        raise PerennialDefect('parse_lost_send', f'expected a task definition, got {type(task).__name__}')
    # SAFETY: the isinstance above proves a `Task` definition; its type arguments are unknown here and this function reads none.
    task = cast('Task[Any, Any, Any]', task)
    read = _read_text_of(text, 'TASK_SEND', keyed=keyed)
    if isinstance(read, InvalidCall):
        return Err(read)
    sent = _task_runs(read.runs, 'TASK_SEND')
    if sent['task_name'] != task.name:
        return Err(_another_definition(f'expected a send of task {task.name!r}, the text is of task {sent["task_name"]!r}'))
    # SAFETY: `raw` is the `repaired` answer of the core for a repeat; `decode_repeat_task_send` refuses every class but the repaired answer of a lost send.
    def decode(raw: object) -> Sent[Any] | AlreadySent[Any]:
        return decode_repeat_task_send(raw, task, keyed=keyed)

    run = task.ref(TaskRunId._from_uuid(sent['runs'][0]))
    return Ok((MaybeKeyedSent if keyed else MaybeSent)(_lost_reply(CallName.SEND, keyed=keyed), run, text, decode))


def parse_lost_start_text(
    workflow: AnyWorkflow, text: str, *, keyed: bool
) -> Ok[Any] | Err[InvalidCall[ParseLostInvalid]]:
    """`workflow.parse_lost_start`: the `MaybeStarted` of a start of `workflow` with no key. `keyed`:
    `workflow.parse_lost_keyed_start`, the `MaybeKeyedStarted` of a start with a key."""
    from perennial._definitions import DurableFunction, Graph

    if not isinstance(workflow, DurableFunction | Graph):
        raise PerennialDefect('parse_lost_start', f'expected a workflow definition, got {type(workflow).__name__}')
    # SAFETY: the isinstance above proves a `DurableFunction` or a `Graph`; `WorkflowDefinition` is that union.
    workflow = cast('WorkflowDefinition', workflow)
    read = _read_text_of(text, 'WORKFLOW_START', keyed=keyed)
    if isinstance(read, InvalidCall):
        return Err(read)
    started = _workflow_runs(read.runs, 'WORKFLOW_START')
    form = 'GRAPH' if isinstance(workflow, Graph) else 'DURABLE_FUNCTION'
    if (started['workflow_name'], started['version'], started['form']) != (workflow.name, workflow.version, form):
        return Err(
            _another_definition(
                f'expected a start of {workflow.name!r} version {workflow.version} ({form}), the text is of '
                f'{started["workflow_name"]!r} version {started["version"]} ({started["form"]})'
            )
        )
    # SAFETY: `raw` is the `repaired` answer of the core for a repeat; `decode_repeat_workflow_start` refuses every class but the repaired answer of a lost start.
    def decode(raw: object) -> Started[Any] | AlreadyStarted[Any]:
        return decode_repeat_workflow_start(raw, workflow, keyed=keyed)

    run: Any = workflow.ref(WorkflowRunId._from_uuid(started['runs'][0]))
    return Ok((MaybeKeyedStarted if keyed else MaybeStarted)(_lost_reply(CallName.START, keyed=keyed), run, text, decode))
