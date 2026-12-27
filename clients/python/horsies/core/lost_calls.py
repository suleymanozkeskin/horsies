"""Reading back stored lost calls (`to_text()` forms) and held calls.

The core gives, from the text of a lost call, the subtag, the run ids and the definition of the runs (`lost_call_runs`):
a task name, or a workflow name, version and form. A ref read back from a text carries that definition.
"""
# pyright: reportPrivateUsage=false

from __future__ import annotations

import typing
import uuid
from collections.abc import Callable
from typing import TYPE_CHECKING, Any, Literal, assert_never, cast

import horsies._core as _core
from horsies._catalog import wire_ops as wo
from horsies._outcomes import (
    BatchSent,
    BatchStarted,
    Err,
    MaybeBatchSent,
    MaybeBatchStarted,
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
from horsies._reasons import (
    CallName,
    HorsiesDefect,
    InvalidCall,
    InvalidCallCode,
    LostReply,
    ReasonSubject,
    ReplyLost,
    RetryCondition,
)
from horsies._runs import (
    AnyTaskRunRef,
    AnyWorkflowRunRef,
    DurableRunRef,
    GraphRunRef,
    TaskRunId,
    TaskRunRef,
    WorkflowRunId,
)
from horsies.core.text_refusal import refused_stored_text, stored_text_refusal
from horsies.core.wire_sends import (
    LostWrite,
    decode_repeat_signal,
    decode_repeat_sos,
    decode_repeat_task_send,
    decode_repeat_workflow_start,
    repaired_of_other_call,
    rerun_replayed,
    send_replayed,
    start_replayed,
    unkeyed_rerun,
    unkeyed_sent,
    unkeyed_started,
)

if TYPE_CHECKING:
    from horsies._codes import ParseInvalid, ParseLostInvalid
    from horsies._definitions import AnyTask, AnyWorkflow, Task, WorkflowDefinition

type _LostRuns = _core.LostTaskRuns | _core.LostWorkflowRuns | _core.LostSignalRuns


def _another_kind(detail: str) -> InvalidCall[Literal[InvalidCallCode.TEXT_OF_ANOTHER_KIND]]:
    """The text is of a lost call that the parse call does not read."""
    return refused_stored_text(InvalidCallCode.TEXT_OF_ANOTHER_KIND, detail)


def _another_definition(detail: str) -> InvalidCall[Literal[InvalidCallCode.TEXT_OF_ANOTHER_DEFINITION]]:
    """The text is of the right call, for another task or workflow than the parse call names."""
    return refused_stored_text(InvalidCallCode.TEXT_OF_ANOTHER_DEFINITION, detail)


def _lost_reply(call: CallName) -> LostReply[Any]:
    return LostReply(
        retry=RetryCondition.ONLY_AS_REPEAT,
        why=ReplyLost(),
        subject=ReasonSubject(call=call, target=None),
        detail='the reply of the call was lost; its stored text was read back',
    )


def _read_text(text: str) -> tuple[_core.LostCallName, _LostRuns] | InvalidCall[ParseInvalid]:
    """The call that a lost-call text names and the runs of that call, or the refusal of the text. The text of a call
    with a key is refused: `app.repeat` takes a call with no key."""
    try:
        subtag = _core.lost_call_subtag(text)
        key = _core.lost_call_key(text)
        runs = _core.lost_call_runs(text)
    except ValueError as err:
        return stored_text_refusal(err)
    if key == 'KEYED':
        return _another_kind(f'the text is of a {subtag} call with a key: the same call again repairs it')
    return subtag, runs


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
            raise HorsiesDefect(
                'lost_call_runs',
                f'the core named the workflow form {form!r}, which is neither GRAPH nor DURABLE_FUNCTION',
            )


def _task_runs(runs: _LostRuns, subtag: _core.LostTaskCallName) -> _core.LostTaskRuns:
    if runs['kind'] != 'TASK':
        raise HorsiesDefect('lost_call_runs', f'the {subtag} text names {runs["kind"]} runs, not task runs')
    return runs


def _workflow_runs(
    runs: _LostRuns, subtag: _core.LostWorkflowCallName | Literal['SIGNAL_OR_START']
) -> _core.LostWorkflowRuns:
    if runs['kind'] != 'WORKFLOW':
        raise HorsiesDefect('lost_call_runs', f'the {subtag} text names {runs["kind"]} runs, not workflow runs')
    return runs


def _signaled_run(runs: _LostRuns) -> uuid.UUID:
    """The run that a lost signal named."""
    if runs['kind'] != 'SIGNAL_TARGET':
        raise HorsiesDefect('lost_call_runs', f'the SIGNAL text names {runs["kind"]} runs, not the run that the signal named')
    return runs['runs'][0]


def encoded_send_decoder(task_name: str) -> Callable[[object], Sent[AnyTaskRunRef]]:
    # SAFETY: `raw` is the `repaired` answer of the core for a repeat, of any class of its catalog; the `isinstance` check refuses every class but the answer of the lost call.
    def decode(raw: object) -> Sent[AnyTaskRunRef]:
        if not isinstance(raw, wo.RepeatAnsRepairedSendTask):
            raise repaired_of_other_call('send', raw)
        item = raw.answer.item
        return unkeyed_sent(_task_ref(item.run, task_name), replayed=send_replayed(item))

    return decode


def encoded_send_batch_decoder(task_name: str) -> Callable[[object], BatchSent[AnyTaskRunRef]]:
    # SAFETY: `raw` is the `repaired` answer of the core for a repeat, of any class of its catalog; the `isinstance` check refuses every class but the answer of the lost call.
    def decode(raw: object) -> BatchSent[AnyTaskRunRef]:
        if not isinstance(raw, wo.RepeatAnsRepairedSendTaskBatch):
            raise repaired_of_other_call('send_batch', raw)
        return BatchSent(
            tuple(unkeyed_sent(_task_ref(item.run, task_name), replayed=send_replayed(item)) for item in raw.answer.items)
        )

    return decode


def encoded_task_rerun_decoder(task_name: str) -> Callable[[object], Rerun[AnyTaskRunRef]]:
    # SAFETY: `raw` is the `repaired` answer of the core for a repeat, of any class of its catalog; the `isinstance` check refuses every class but the answer of the lost call.
    def decode(raw: object) -> Rerun[AnyTaskRunRef]:
        if not isinstance(raw, wo.RepeatAnsRepairedRerunTaskRun):
            raise repaired_of_other_call('rerun of a task run', raw)
        return unkeyed_rerun(_task_ref(raw.answer.run, task_name), replayed=rerun_replayed(raw.answer))

    return decode


def encoded_start_decoder(runs: _core.LostWorkflowRuns) -> Callable[[object], Started[AnyWorkflowRunRef]]:
    # SAFETY: `raw` is the `repaired` answer of the core for a repeat, of any class of its catalog; the `isinstance` check refuses every class but the answer of the lost call.
    def decode(raw: object) -> Started[AnyWorkflowRunRef]:
        if not isinstance(raw, wo.RepeatAnsRepairedStartWorkflow):
            raise repaired_of_other_call('start', raw)
        item = raw.answer.answer.item
        return unkeyed_started(_workflow_ref(item.run, runs), replayed=start_replayed(item))

    return decode


def encoded_start_batch_decoder(runs: _core.LostWorkflowRuns) -> Callable[[object], BatchStarted[AnyWorkflowRunRef]]:
    # SAFETY: `raw` is the `repaired` answer of the core for a repeat, of any class of its catalog; the `isinstance` check refuses every class but the answer of the lost call.
    def decode(raw: object) -> BatchStarted[AnyWorkflowRunRef]:
        if not isinstance(raw, wo.RepeatAnsRepairedStartWorkflowBatch):
            raise repaired_of_other_call('start_batch', raw)
        return BatchStarted(
            tuple(
                unkeyed_started(_workflow_ref(item.run, runs), replayed=start_replayed(item))
                for item in raw.answer.answer.items
            )
        )

    return decode


def encoded_workflow_rerun_decoder(runs: _core.LostWorkflowRuns) -> Callable[[object], Rerun[AnyWorkflowRunRef]]:
    # SAFETY: `raw` is the `repaired` answer of the core for a repeat, of any class of its catalog; the `isinstance` check refuses every class but the answer of the lost call.
    def decode(raw: object) -> Rerun[AnyWorkflowRunRef]:
        if not isinstance(raw, wo.RepeatAnsRepairedRerunWorkflowRun):
            raise repaired_of_other_call('rerun of a workflow run', raw)
        return unkeyed_rerun(
            _workflow_ref(raw.answer.answer.run, runs), replayed=rerun_replayed(raw.answer.answer)
        )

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

    return MaybeSignaledOrStarted(_lost_reply(CallName.SIGNAL_OR_START), _workflow_ref(runs['runs'][0], runs), text, decode)


def _maybe_of_task_text(text: str, subtag: _core.LostTaskCallName, runs: _core.LostTaskRuns) -> LostWrite:
    name = runs['task_name']
    refs = tuple(_task_ref(run, name) for run in runs['runs'])
    match subtag:
        case 'TASK_SEND':
            return MaybeSent(_lost_reply(CallName.SEND), refs[0], text, encoded_send_decoder(name))
        case 'TASK_SEND_BATCH':
            return MaybeBatchSent(_lost_reply(CallName.SEND_BATCH), refs, text, encoded_send_batch_decoder(name))
        case 'TASK_RERUN':
            return MaybeRerun(_lost_reply(CallName.RERUN), refs[0], text, encoded_task_rerun_decoder(name))
        case _:
            assert_never(subtag)


def _maybe_of_workflow_text(text: str, subtag: _core.LostWorkflowCallName, runs: _core.LostWorkflowRuns) -> LostWrite:
    refs = tuple(_workflow_ref(run, runs) for run in runs['runs'])
    match subtag:
        case 'WORKFLOW_START':
            return MaybeStarted(_lost_reply(CallName.START), refs[0], text, encoded_start_decoder(runs))
        case 'WORKFLOW_START_BATCH':
            return MaybeBatchStarted(_lost_reply(CallName.START_BATCH), refs, text, encoded_start_batch_decoder(runs))
        case 'WORKFLOW_RERUN':
            return MaybeRerun(_lost_reply(CallName.RERUN), refs[0], text, encoded_workflow_rerun_decoder(runs))
        case _:
            assert_never(subtag)


def parse_lost_call_text(text: str) -> Ok[Any] | Err[InvalidCall[ParseInvalid]]:
    """`parse_lost_call`: the `Maybe...` outcome of any lost write that `app.repeat` takes."""
    read = _read_text(text)
    if isinstance(read, InvalidCall):
        return Err(read)
    subtag, runs = read
    match subtag:
        case 'TASK_SEND' | 'TASK_SEND_BATCH' | 'TASK_RERUN':
            return Ok(_maybe_of_task_text(text, subtag, _task_runs(runs, subtag)))
        case 'WORKFLOW_START' | 'WORKFLOW_START_BATCH' | 'WORKFLOW_RERUN':
            return Ok(_maybe_of_workflow_text(text, subtag, _workflow_runs(runs, subtag)))
        case 'SIGNAL':
            return Ok(MaybeSignaled(_lost_reply(CallName.SIGNAL), text, _signal_decoder(_signaled_run(runs))))
        case 'SIGNAL_OR_START':
            return Ok(_maybe_of_signal_or_start_text(text, _workflow_runs(runs, subtag)))
        case _:
            assert_never(subtag)


def parse_lost_send_text(task: AnyTask, text: str) -> Ok[Any] | Err[InvalidCall[ParseLostInvalid]]:
    """`task.parse_lost_send`: the `MaybeSent` of a send of `task` with no key."""
    from horsies._definitions import Task as TaskDefinition

    if not isinstance(task, TaskDefinition):
        raise HorsiesDefect('parse_lost_send', f'expected a task definition, got {type(task).__name__}')
    # SAFETY: the isinstance above proves a `Task` definition; its type arguments are unknown here and this function reads none.
    task = cast('Task[Any, Any, Any]', task)
    read = _read_text(text)
    if isinstance(read, InvalidCall):
        return Err(read)
    subtag, runs = read
    if subtag != 'TASK_SEND':
        return Err(_another_kind(f'expected TASK_SEND lost call, got {subtag}'))
    sent = _task_runs(runs, subtag)
    if sent['task_name'] != task.name:
        return Err(_another_definition(f'expected a send of task {task.name!r}, the text is of task {sent["task_name"]!r}'))
    # SAFETY: `raw` is the `repaired` answer of the core for a repeat; `decode_repeat_task_send` refuses every class but the repaired answer of a lost send.
    def decode(raw: object) -> Sent[Any]:
        return decode_repeat_task_send(raw, task)

    run = task.ref(TaskRunId._from_uuid(sent['runs'][0]))
    return Ok(MaybeSent(_lost_reply(CallName.SEND), run, text, decode))


def parse_lost_start_text(workflow: AnyWorkflow, text: str) -> Ok[Any] | Err[InvalidCall[ParseLostInvalid]]:
    """`workflow.parse_lost_start`: the `MaybeStarted` of a start of `workflow` with no key."""
    from horsies._definitions import DurableFunction, Graph

    if not isinstance(workflow, DurableFunction | Graph):
        raise HorsiesDefect('parse_lost_start', f'expected a workflow definition, got {type(workflow).__name__}')
    # SAFETY: the isinstance above proves a `DurableFunction` or a `Graph`; `WorkflowDefinition` is that union.
    workflow = cast('WorkflowDefinition', workflow)
    read = _read_text(text)
    if isinstance(read, InvalidCall):
        return Err(read)
    subtag, runs = read
    if subtag != 'WORKFLOW_START':
        return Err(_another_kind(f'expected WORKFLOW_START lost call, got {subtag}'))
    started = _workflow_runs(runs, subtag)
    form = 'GRAPH' if isinstance(workflow, Graph) else 'DURABLE_FUNCTION'
    if (started['workflow_name'], started['version'], started['form']) != (workflow.name, workflow.version, form):
        return Err(
            _another_definition(
                f'expected a start of {workflow.name!r} version {workflow.version} ({form}), the text is of '
                f'{started["workflow_name"]!r} version {started["version"]} ({started["form"]})'
            )
        )
    # SAFETY: `raw` is the `repaired` answer of the core for a repeat; `decode_repeat_workflow_start` refuses every class but the repaired answer of a lost start.
    def decode(raw: object) -> Started[Any]:
        return decode_repeat_workflow_start(raw, workflow)

    run: Any = workflow.ref(WorkflowRunId._from_uuid(started['runs'][0]))
    return Ok(MaybeStarted(_lost_reply(CallName.START), run, text, decode))
