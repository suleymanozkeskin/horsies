"""Reading back stored lost calls (`to_text()` forms) and held calls.

The core gives, from the text of a lost call, the subtag, the run ids and the definition of the runs (`lost_call_runs`):
a task name, or a workflow name, version and form. A ref read back from a text carries that definition.
"""
# pyright: reportPrivateUsage=false

from __future__ import annotations

import typing
import uuid
from collections.abc import Callable
from typing import TYPE_CHECKING, Any, assert_never, cast

import horsies._core as _core
from horsies._catalog import wire_ops as wo
from horsies._outcomes import (
    Err,
    MaybeBatchSent,
    MaybeBatchStarted,
    MaybeRerun,
    MaybeSent,
    MaybeSignaled,
    MaybeStarted,
    Ok,
    Rerun,
    Sent,
    BatchSent,
    BatchStarted,
    Signaled,
    Started,
)
from horsies._reasons import (
    CallName,
    HorsiesDefect,
    InvalidCall,
    InvalidCallCode,
    LostReply,
    ReasonSubject,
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
from horsies.core.wire_sends import (
    LostWrite,
    _decode_repeat_signal,
    decode_repeat_task_send,
    decode_repeat_workflow_start,
    rerun_replayed,
)

if TYPE_CHECKING:
    from horsies._codes import ParseInvalid, ParseLostInvalid
    from horsies._definitions import AnyTask, AnyWorkflow, Task, WorkflowDefinition

type _LostRuns = _core.LostTaskRuns | _core.LostWorkflowRuns | _core.LostSignalRuns


def _parse_error(text_error: ValueError, call: CallName) -> InvalidCall[Any]:
    raw = str(text_error)
    code_text, _, detail = raw.partition('|')
    if not detail:
        code_text = InvalidCallCode.TEXT_FORM_MALFORMED.value
        detail = raw
    try:
        code = InvalidCallCode(code_text)
    except ValueError:
        code = InvalidCallCode.TEXT_FORM_MALFORMED
    return InvalidCall(code=code, field='text', subject=ReasonSubject(call=call, target=None), detail=detail)


def _another_kind(detail: str) -> InvalidCall[Any]:
    return InvalidCall(
        code=InvalidCallCode.TEXT_OF_ANOTHER_KIND,
        field='text',
        subject=ReasonSubject(call=CallName.PARSE, target=None),
        detail=detail,
    )


def _lost_reply(call: CallName) -> LostReply[Any]:
    return LostReply(
        retry=RetryCondition.ONLY_AS_REPEAT,
        subject=ReasonSubject(call=call, target=None),
        detail='the reply of the call was lost; its stored text was read back',
    )


def _read_text(text: str) -> tuple[str, _LostRuns] | InvalidCall[Any]:
    """The subtag and the runs of a lost-call text, or the refusal of the text."""
    try:
        subtag = _core.lost_call_subtag(text)
        runs = _core.lost_call_runs(text)
    except ValueError as err:
        return _parse_error(err, CallName.PARSE)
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


def _task_runs(runs: _LostRuns, subtag: str) -> _core.LostTaskRuns:
    if runs['kind'] != 'TASK':
        raise HorsiesDefect('lost_call_runs', f'the {subtag} text names {runs["kind"]} runs, not task runs')
    return runs


def _workflow_runs(runs: _LostRuns, subtag: str) -> _core.LostWorkflowRuns:
    if runs['kind'] != 'WORKFLOW':
        raise HorsiesDefect('lost_call_runs', f'the {subtag} text names {runs["kind"]} runs, not workflow runs')
    return runs


def _encoded_task_decoder(
    task_name: str,
) -> Callable[[object], Sent[AnyTaskRunRef] | BatchSent[AnyTaskRunRef] | Rerun[AnyTaskRunRef]]:
    # SAFETY: `raw` is the `repaired` answer of the core for a repeat, of any class of its catalog; the match takes the repaired answers of a lost task call and refuses any other with `HorsiesDefect`.
    def decode(raw: object) -> Sent[AnyTaskRunRef] | BatchSent[AnyTaskRunRef] | Rerun[AnyTaskRunRef]:
        match raw:
            case wo.RepeatAnsRepairedSendTask() as sent:
                item = sent.answer.item
                return Sent(_task_ref(item.run, task_name), isinstance(item, wo.RepeatAnsRepairedSendTaskAnswerItemReplayed))
            case wo.RepeatAnsRepairedSendTaskBatch() as batch:
                return BatchSent(
                    tuple(
                        Sent(
                            _task_ref(item.run, task_name),
                            isinstance(item, wo.RepeatAnsRepairedSendTaskBatchAnswerItemsItemReplayed),
                        )
                        for item in batch.answer.items
                    )
                )
            case wo.RepeatAnsRepairedRerunTaskRun() as rerun:
                return Rerun(_task_ref(rerun.answer.run, task_name), rerun_replayed(rerun.answer))
            case _:
                raise HorsiesDefect('repeat', f'a lost task call was repaired with {type(raw).__name__}')

    return decode


def _encoded_workflow_decoder(
    runs: _core.LostWorkflowRuns,
) -> Callable[
    [object], Started[AnyWorkflowRunRef] | BatchStarted[AnyWorkflowRunRef] | Rerun[AnyWorkflowRunRef]
]:
    # SAFETY: `raw` is the `repaired` answer of the core for a repeat, of any class of its catalog; the match takes the repaired answers of a lost workflow call and refuses any other with `HorsiesDefect`.
    def decode(raw: object) -> Started[AnyWorkflowRunRef] | BatchStarted[AnyWorkflowRunRef] | Rerun[AnyWorkflowRunRef]:
        match raw:
            case wo.RepeatAnsRepairedStartWorkflow() as started:
                item = started.answer.answer.item
                return Started(
                    _workflow_ref(item.run, runs), isinstance(item, wo.RepeatAnsRepairedStartWorkflowAnswerAnswerItemReplayed)
                )
            case wo.RepeatAnsRepairedStartWorkflowBatch() as batch:
                return BatchStarted(
                    tuple(
                        Started(
                            _workflow_ref(item.run, runs),
                            isinstance(item, wo.RepeatAnsRepairedStartWorkflowBatchAnswerAnswerItemsItemReplayed),
                        )
                        for item in batch.answer.answer.items
                    )
                )
            case wo.RepeatAnsRepairedRerunWorkflowRun() as rerun:
                return Rerun(_workflow_ref(rerun.answer.answer.run, runs), rerun_replayed(rerun.answer.answer))
            case _:
                raise HorsiesDefect('repeat', f'a lost workflow call was repaired with {type(raw).__name__}')

    return decode


def _signal_decoder(run: uuid.UUID) -> Callable[[object], Signaled]:
    # SAFETY: `raw` is the `repaired` answer of the core for a repeat, of any class of its catalog; `_decode_repeat_signal` refuses every class but the repaired answer of a lost signal.
    def decode(raw: object) -> Signaled:
        return _decode_repeat_signal(raw, WorkflowRunId._from_uuid(run), typing.Never)

    return decode


def _maybe_of_task_text(text: str, subtag: str, runs: _core.LostTaskRuns) -> LostWrite:
    refs = tuple(_task_ref(run, runs['task_name']) for run in runs['runs'])
    decoder = _encoded_task_decoder(runs['task_name'])
    match subtag:
        case 'TASK_SEND':
            return MaybeSent(_lost_reply(CallName.SEND), refs[0], text, decoder)
        case 'TASK_SEND_BATCH':
            return MaybeBatchSent(_lost_reply(CallName.SEND_BATCH), refs, text, decoder)
        case 'TASK_RERUN':
            return MaybeRerun(_lost_reply(CallName.RERUN), refs[0], text, decoder)
        case _:
            raise HorsiesDefect('lost_call_runs', f'the {subtag} text names task runs')


def _maybe_of_workflow_text(text: str, subtag: str, runs: _core.LostWorkflowRuns) -> LostWrite:
    refs = tuple(_workflow_ref(run, runs) for run in runs['runs'])
    decoder = _encoded_workflow_decoder(runs)
    match subtag:
        case 'WORKFLOW_START':
            return MaybeStarted(_lost_reply(CallName.START), refs[0], text, decoder)
        case 'WORKFLOW_START_BATCH':
            return MaybeBatchStarted(_lost_reply(CallName.START_BATCH), refs, text, decoder)
        case 'WORKFLOW_RERUN':
            return MaybeRerun(_lost_reply(CallName.RERUN), refs[0], text, decoder)
        case _:
            raise HorsiesDefect('lost_call_runs', f'the {subtag} text names workflow runs')


def parse_lost_call_text(text: str) -> Ok[Any] | Err[InvalidCall[ParseInvalid]]:
    """`parse_lost_call`: the `Maybe...` outcome of any lost write that `app.repeat` takes."""
    read = _read_text(text)
    if isinstance(read, InvalidCall):
        return Err(read)
    subtag, runs = read
    match runs['kind']:
        case 'TASK':
            return Ok(_maybe_of_task_text(text, subtag, _task_runs(runs, subtag)))
        case 'WORKFLOW':
            return Ok(_maybe_of_workflow_text(text, subtag, _workflow_runs(runs, subtag)))
        case 'SIGNAL_TARGET':
            if subtag != 'SIGNAL':
                return Err(_another_kind(f'a {subtag} lost call is not one that app.repeat takes'))
            return Ok(MaybeSignaled(_lost_reply(CallName.SIGNAL), text, _signal_decoder(runs['runs'][0])))
        case _:
            assert_never(runs['kind'])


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
    if subtag != 'TASK_SEND' or runs['kind'] != 'TASK':
        return Err(_another_kind(f'expected TASK_SEND lost call, got {subtag}'))
    if runs['task_name'] != task.name:
        return Err(_another_kind(f'expected a send of task {task.name!r}, the text is of task {runs["task_name"]!r}'))
    # SAFETY: `raw` is the `repaired` answer of the core for a repeat; `decode_repeat_task_send` refuses every class but the repaired answer of a lost send.
    def decode(raw: object) -> Sent[Any]:
        return decode_repeat_task_send(raw, task)

    run = task.ref(TaskRunId._from_uuid(runs['runs'][0]))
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
    if subtag != 'WORKFLOW_START' or runs['kind'] != 'WORKFLOW':
        return Err(_another_kind(f'expected WORKFLOW_START lost call, got {subtag}'))
    form = 'GRAPH' if isinstance(workflow, Graph) else 'DURABLE_FUNCTION'
    if (runs['workflow_name'], runs['version'], runs['form']) != (workflow.name, workflow.version, form):
        return Err(
            _another_kind(
                f'expected a start of {workflow.name!r} version {workflow.version} ({form}), the text is of '
                f'{runs["workflow_name"]!r} version {runs["version"]} ({runs["form"]})'
            )
        )
    # SAFETY: `raw` is the `repaired` answer of the core for a repeat; `decode_repeat_workflow_start` refuses every class but the repaired answer of a lost start.
    def decode(raw: object) -> Started[Any]:
        return decode_repeat_workflow_start(raw, workflow)

    run: Any = workflow.ref(WorkflowRunId._from_uuid(runs['runs'][0]))
    return Ok(MaybeStarted(_lost_reply(CallName.START), run, text, decode))
