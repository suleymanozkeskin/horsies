"""The parse calls of a stored text: an id, a cursor, a held call or a lost call that `to_text()` gave.

The core reads the text. A text that does not read back is an `InvalidCall` with a code that the parse call declares. A
refusal of the core that no parse call declares is a defect that names it.
"""

from __future__ import annotations

import base64
import hashlib
import uuid
from collections.abc import Callable
from datetime import timedelta
from typing import Any, Final, Literal, get_args

import pytest

import perennial
import perennial._core as _core
from perennial._catalog import wire_ops as wo
from perennial._codes import ParseInvalid
from perennial._reasons import CallName, PerennialDefect, InvalidCallCode
from perennial.core.lost_calls import (
    encoded_send_batch_decoder,
    encoded_send_decoder,
    encoded_start_batch_decoder,
    encoded_start_decoder,
    encoded_task_rerun_decoder,
    encoded_workflow_rerun_decoder,
)
from perennial.core.text_refusal import stored_text_refusal
from perennial.core.wire_sends import (
    decode_repeat_signal,
    decode_repeat_sos,
    decode_repeat_task_batch,
    decode_repeat_task_rerun,
    decode_repeat_wf_batch,
    decode_repeat_wf_rerun,
    decode_repeat_task_send,
    decode_repeat_workflow_start,
)

type _Parse = Callable[[str], perennial.Ok[Any] | perennial.Err[perennial.InvalidCall[Any]]]

_RUN: Final = uuid.UUID('01900000-0000-7000-8000-00000000000a')

# Each kind of text: its parse call, its prefix, its kind byte, the characters of a text that is too long (after the
# prefix), and the most bytes that a text of the kind has.
_KINDS: Final[tuple[tuple[str, _Parse, str, int, int, int], ...]] = (
    ('TaskRunId', perennial.TaskRunId.parse, 'tr_', 1, 5_000, 128),
    ('WorkflowRunId', perennial.WorkflowRunId.parse, 'wr_', 2, 5_000, 128),
    ('QuarantineId', perennial.QuarantineId.parse, 'qr_', 3, 5_000, 128),
    ('WorkerId', perennial.WorkerId.parse, 'wk_', 4, 5_000, 64),
    ('ChildProcessIncidentId', perennial.ChildProcessIncidentId.parse, 'ci_', 10, 5_000, 64),
    ('FeedPosition', perennial.FeedPosition.parse, 'fp_', 5, 5_000, 64),
    ('ChangeToken', perennial.ChangeToken.parse, 'ct_', 6, 5_000, 256),
    ('PageCursor', perennial.PageCursor.parse, 'pc_', 7, 5_000, 1_024),
    ('HeldCall', perennial.HeldCall.parse, 'dc_', 8, 32_768, 32_768),
)
_each_kind = pytest.mark.parametrize(
    ('kind', 'parse', 'prefix', 'kind_byte', 'too_many', 'size_limit'), _KINDS, ids=[row[0] for row in _KINDS]
)


def _header(version: int, kind_byte: int) -> str:
    """The first letters of the body of a text: its format version and its kind."""
    return base64.urlsafe_b64encode(bytes((version, kind_byte, 0))).decode('ascii')


@perennial.task('stored_text_echo', execution=perennial.Execution.SHARED, timeout=timedelta(seconds=10))
async def _echo(attempt: perennial.AsyncAttempt, text: str) -> perennial.TaskResult[str]:
    _ = attempt
    return perennial.Ok(text)


@perennial.durable_function('stored_text_flow', version=2, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.NO_DEADLINE)
async def _flow(ctx: perennial.AsyncWorkflowContext, x: int) -> perennial.WorkflowResult[int]:
    _ = ctx
    return perennial.Ok(x)


@perennial.graph('stored_text_graph', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.NO_DEADLINE, check_inputs=('a',))
def _graph(g: perennial.GraphBuilder, text: str) -> perennial.GraphEnd[str]:
    node = g.task('only', _echo, text)
    return g.end(output=node, completes_when=perennial.AllOf(node))


def _refused(answer: perennial.Ok[Any] | perennial.Err[perennial.InvalidCall[Any]]) -> perennial.InvalidCall[Any]:
    assert isinstance(answer, perennial.Err), answer
    assert (answer.error.field, answer.error.subject.call) == ('text', CallName.PARSE)
    return answer.error


# --- A text that does not read back


@_each_kind
def test_a_text_above_the_size_limit_of_its_kind_is_malformed_and_the_refusal_names_its_size_and_the_limit(
    kind: str, parse: _Parse, prefix: str, kind_byte: int, too_many: int, size_limit: int
) -> None:
    header = _header(1, kind_byte)
    refused = _refused(parse(prefix + header + 'A' * (too_many - len(header))))
    assert refused.code is InvalidCallCode.TEXT_FORM_MALFORMED
    assert refused.detail == f'{kind} text form of {len(prefix) + too_many} UTF-8 bytes exceeds maximum of {size_limit} bytes'


@_each_kind
def test_a_newer_format_text_above_the_size_limit_of_its_kind_reports_newer_format(
    kind: str, parse: _Parse, prefix: str, kind_byte: int, too_many: int, size_limit: int
) -> None:
    _ = size_limit
    header = _header(2, kind_byte)
    refused = _refused(parse(prefix + header + 'A' * (too_many - len(header))))
    assert refused.code is InvalidCallCode.TEXT_FROM_NEWER_FORMAT


@_each_kind
def test_a_text_of_the_largest_size_of_its_kind_is_not_refused_for_its_size(
    kind: str, parse: _Parse, prefix: str, kind_byte: int, too_many: int, size_limit: int
) -> None:
    _ = too_many
    header = _header(1, kind_byte)
    refused = _refused(parse(prefix + header + 'A' * (size_limit - len(prefix) - len(header))))
    assert refused.code is InvalidCallCode.TEXT_FORM_MALFORMED
    assert refused.detail.startswith(f'malformed {kind} text form'), refused.detail


@pytest.mark.parametrize('parse', [*(row[1] for row in _KINDS), perennial.parse_lost_call], ids=[*(row[0] for row in _KINDS), 'lost call'])
def test_a_text_that_utf8_cannot_encode_is_malformed(parse: _Parse) -> None:
    refused = _refused(parse('tr_\ud800'))
    assert refused.code is InvalidCallCode.TEXT_FORM_MALFORMED
    assert 'surrogates not allowed' in refused.detail


def test_each_refusal_of_the_core_gives_a_code_that_every_parse_call_declares() -> None:
    answers = {
        code: stored_text_refusal(ValueError(f'{code}|why | how'))
        for code in ('TEXT_FORM_MALFORMED', 'TEXT_SIZE_OUT_OF_RANGE', 'TEXT_OF_ANOTHER_KIND', 'TEXT_FROM_NEWER_FORMAT')
    }
    assert {code: refused.code for code, refused in answers.items()} == {
        'TEXT_FORM_MALFORMED': InvalidCallCode.TEXT_FORM_MALFORMED,
        'TEXT_SIZE_OUT_OF_RANGE': InvalidCallCode.TEXT_FORM_MALFORMED,
        'TEXT_OF_ANOTHER_KIND': InvalidCallCode.TEXT_OF_ANOTHER_KIND,
        'TEXT_FROM_NEWER_FORMAT': InvalidCallCode.TEXT_FROM_NEWER_FORMAT,
    }
    assert {refused.code for refused in answers.values()} == set(get_args(ParseInvalid.__value__))
    assert {refused.detail for refused in answers.values()} == {'why | how'}


@pytest.mark.parametrize('core_error', ['A_NEW_CODE|why', 'TEXT_OF_ANOTHER_DEFINITION|why', 'an error with no code'])
@pytest.mark.parametrize(
    ('core_function', 'parse'),
    [
        ('parse_task_run_id', perennial.TaskRunId.parse),
        ('parse_deferred_call', perennial.HeldCall.parse),
        ('lost_call_subtag', perennial.parse_lost_call),
    ],
)
def test_a_refusal_of_the_core_that_no_parse_call_declares_is_a_defect_that_names_it(
    core_function: str, parse: _Parse, core_error: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    def refuse(text: str) -> None:
        _ = text
        raise ValueError(core_error)

    monkeypatch.setattr(f'perennial._core.{core_function}', refuse)
    with pytest.raises(PerennialDefect, match=core_error.partition('|')[0]):
        parse('tr_text')


# --- A text of a lost call that the parse call does not take


def _core_reads(
    monkeypatch: pytest.MonkeyPatch, call: str, runs: dict[str, str | int], *, key: Literal['KEYED', 'UNKEYED'] = 'UNKEYED'
) -> None:
    """Each text reads as the lost `call` of one run, with the facts that the core gives for that call."""

    def subtag_of(text: str) -> str:
        _ = text
        return call

    def key_of(text: str) -> str:
        _ = text
        return key

    def runs_of(text: str) -> dict[str, list[uuid.UUID] | str | int]:
        _ = text
        return {'runs': [_RUN], **runs}

    monkeypatch.setattr('perennial._core.lost_call_subtag', subtag_of)
    monkeypatch.setattr('perennial._core.lost_call_key', key_of)
    monkeypatch.setattr('perennial._core.lost_call_runs', runs_of)


_ECHO_RUN: Final[dict[str, str | int]] = {'kind': 'TASK', 'task_name': 'stored_text_echo'}
_FLOW_RUN: Final[dict[str, str | int]] = {
    'kind': 'WORKFLOW',
    'workflow_name': 'stored_text_flow',
    'version': 2,
    'form': 'DURABLE_FUNCTION',
}


@pytest.mark.parametrize(
    ('call', 'runs', 'outcome'),
    [
        ('TASK_SEND', _ECHO_RUN, perennial.MaybeSent),
        ('TASK_SEND_BATCH', _ECHO_RUN, perennial.MaybeBatchSent),
        ('TASK_RERUN', _ECHO_RUN, perennial.MaybeRerun),
        ('WORKFLOW_START', _FLOW_RUN, perennial.MaybeStarted),
        ('WORKFLOW_START_BATCH', _FLOW_RUN, perennial.MaybeBatchStarted),
        ('WORKFLOW_RERUN', _FLOW_RUN, perennial.MaybeRerun),
        ('SIGNAL', {'kind': 'SIGNAL_TARGET'}, perennial.MaybeSignaled),
        ('SIGNAL_OR_START', _FLOW_RUN, perennial.MaybeSignaledOrStarted),
    ],
)
def test_the_text_of_each_lost_call_that_a_repeat_takes_reads_back_as_its_outcome(
    call: str, runs: dict[str, str | int], outcome: type, monkeypatch: pytest.MonkeyPatch
) -> None:
    _core_reads(monkeypatch, call, runs)
    read = perennial.parse_lost_call('ou_text')
    assert isinstance(read, perennial.Ok), read
    assert isinstance(read.value, outcome)


@pytest.mark.parametrize(
    ('call', 'runs', 'outcome'),
    [
        ('TASK_SEND', _ECHO_RUN, perennial.MaybeKeyedSent),
        ('TASK_SEND_BATCH', _ECHO_RUN, perennial.MaybeKeyedBatchSent),
        ('TASK_RERUN', _ECHO_RUN, perennial.MaybeKeyedRerun),
        ('WORKFLOW_START', _FLOW_RUN, perennial.MaybeKeyedStarted),
        ('WORKFLOW_START_BATCH', _FLOW_RUN, perennial.MaybeKeyedBatchStarted),
        ('WORKFLOW_RERUN', _FLOW_RUN, perennial.MaybeKeyedRerun),
        ('SIGNAL', {'kind': 'SIGNAL_TARGET'}, perennial.MaybeKeyedSignaled),
    ],
)
def test_the_text_of_a_lost_call_with_a_key_reads_back_as_the_keyed_outcome_of_its_call(
    call: str, runs: dict[str, str | int], outcome: type, monkeypatch: pytest.MonkeyPatch
) -> None:
    _core_reads(monkeypatch, call, runs, key='KEYED')
    read = perennial.parse_lost_call('ou_text')
    assert isinstance(read, perennial.Ok), read
    assert isinstance(read.value, outcome)
    assert read.value.reason.retry is perennial.RetryCondition.SAME_CALL_AGAIN


@pytest.mark.parametrize(
    ('call', 'runs', 'key', 'parse'),
    [
        ('TASK_SEND', _ECHO_RUN, 'KEYED', _echo.parse_lost_send),
        ('TASK_SEND', _ECHO_RUN, 'UNKEYED', _echo.parse_lost_keyed_send),
        ('WORKFLOW_START', _FLOW_RUN, 'KEYED', _flow.parse_lost_start),
        ('WORKFLOW_START', _FLOW_RUN, 'UNKEYED', _flow.parse_lost_keyed_start),
    ],
)
def test_a_typed_parse_call_refuses_the_text_of_a_call_that_differs_from_it_in_its_key(
    call: str, runs: dict[str, str | int], key: Literal['KEYED', 'UNKEYED'], parse: _Parse, monkeypatch: pytest.MonkeyPatch
) -> None:
    _core_reads(monkeypatch, call, runs, key=key)
    refused = _refused(parse('ou_text'))
    assert refused.code is InvalidCallCode.TEXT_OF_ANOTHER_KIND
    assert call in refused.detail


def test_a_lost_send_of_another_task_is_a_text_of_another_definition(monkeypatch: pytest.MonkeyPatch) -> None:
    _core_reads(monkeypatch, 'TASK_SEND', {**_ECHO_RUN, 'task_name': 'another_task'})
    refused = _refused(_echo.parse_lost_send('ou_text'))
    assert refused.code is InvalidCallCode.TEXT_OF_ANOTHER_DEFINITION
    assert 'another_task' in refused.detail


@pytest.mark.parametrize('changed', [{'workflow_name': 'another_flow'}, {'version': 1}, {'form': 'GRAPH'}])
def test_a_lost_start_of_another_workflow_version_or_form_is_a_text_of_another_definition(
    changed: dict[str, str | int], monkeypatch: pytest.MonkeyPatch
) -> None:
    _core_reads(monkeypatch, 'WORKFLOW_START', {**_FLOW_RUN, **changed})
    assert _refused(_flow.parse_lost_start('ou_text')).code is InvalidCallCode.TEXT_OF_ANOTHER_DEFINITION


def test_a_lost_call_of_another_kind_is_refused_by_the_parse_call_of_a_definition(monkeypatch: pytest.MonkeyPatch) -> None:
    _core_reads(monkeypatch, 'TASK_SEND_BATCH', _ECHO_RUN)
    assert _refused(_echo.parse_lost_send('ou_text')).code is InvalidCallCode.TEXT_OF_ANOTHER_KIND
    _core_reads(monkeypatch, 'WORKFLOW_RERUN', _FLOW_RUN)
    assert _refused(_flow.parse_lost_start('ou_text')).code is InvalidCallCode.TEXT_OF_ANOTHER_KIND
    _core_reads(monkeypatch, 'TASK_SEND', _ECHO_RUN)
    assert _refused(_graph.parse_lost_start('ou_text')).code is InvalidCallCode.TEXT_OF_ANOTHER_KIND


# --- The answer of a repeat



def _task_run_id() -> perennial.TaskRunId:
    parsed = perennial.TaskRunId.parse(_core.format_task_run_id(_RUN))
    assert isinstance(parsed, perennial.Ok), parsed
    return parsed.value


def _workflow_run_id() -> perennial.WorkflowRunId:
    parsed = perennial.WorkflowRunId.parse(_core.format_workflow_run_id(_RUN))
    assert isinstance(parsed, perennial.Ok), parsed
    return parsed.value


_ECHO_REF: Final = _echo.ref(_task_run_id())
_FLOW_REF: Final = _flow.ref(_workflow_run_id())
_REPAIRED: Final[tuple[type, ...]] = get_args(wo.RepeatAnsRepaired.__value__)
_LOST_FLOW: Final[_core.LostWorkflowRuns] = {
    'kind': 'WORKFLOW',
    'runs': [_RUN],
    'workflow_name': 'stored_text_flow',
    'version': 2,
    'form': 'DURABLE_FUNCTION',
}


# Each reader of the answer of a repeat, and the answers that it takes.
_DECODERS: Final[tuple[tuple[str, Callable[[object], object], set[type]], ...]] = (
    ('send', lambda raw: decode_repeat_task_send(raw, _echo, keyed=False), {wo.RepeatAnsRepairedSendTask}),
    ('send_batch', lambda raw: decode_repeat_task_batch(raw, _echo, keyed=False), {wo.RepeatAnsRepairedSendTaskBatch}),
    ('start', lambda raw: decode_repeat_workflow_start(raw, _flow, keyed=False), {wo.RepeatAnsRepairedStartWorkflow}),
    ('start_batch', lambda raw: decode_repeat_wf_batch(raw, _flow, keyed=False), {wo.RepeatAnsRepairedStartWorkflowBatch}),
    ('signal', lambda raw: decode_repeat_signal(raw, _FLOW_REF.id, str), {wo.RepeatAnsRepairedSignalWorkflow}),
    ('signal_or_start', lambda raw: decode_repeat_sos(raw, _flow.ref, str), {wo.RepeatAnsRepairedSignalOrStartWorkflow}),
    ('rerun of a task run', lambda raw: decode_repeat_task_rerun(raw, _ECHO_REF, keyed=False), {wo.RepeatAnsRepairedRerunTaskRun}),
    ('rerun of a workflow run', lambda raw: decode_repeat_wf_rerun(raw, _FLOW_REF, keyed=False), {wo.RepeatAnsRepairedRerunWorkflowRun}),
    # The readers of a text that names its definition and has no definition of the program.
    ('send', encoded_send_decoder('stored_text_echo'), {wo.RepeatAnsRepairedSendTask}),
    ('send_batch', encoded_send_batch_decoder('stored_text_echo'), {wo.RepeatAnsRepairedSendTaskBatch}),
    ('rerun of a task run', encoded_task_rerun_decoder('stored_text_echo'), {wo.RepeatAnsRepairedRerunTaskRun}),
    ('start', encoded_start_decoder(_LOST_FLOW), {wo.RepeatAnsRepairedStartWorkflow}),
    ('start_batch', encoded_start_batch_decoder(_LOST_FLOW), {wo.RepeatAnsRepairedStartWorkflowBatch}),
    ('rerun of a workflow run', encoded_workflow_rerun_decoder(_LOST_FLOW), {wo.RepeatAnsRepairedRerunWorkflowRun}),
)


@pytest.mark.parametrize(('lost', 'decode', 'own_answers'), _DECODERS, ids=[row[0] for row in _DECODERS])
def test_a_repeat_that_is_answered_for_another_call_is_a_defect_that_names_both_calls(
    lost: str, decode: Callable[[object], object], own_answers: set[type]
) -> None:
    assert own_answers < set(_REPAIRED)
    for answer in _REPAIRED:
        if answer not in own_answers:
            with pytest.raises(PerennialDefect, match=rf'a lost {lost} got the answer of a .+ \({answer.__name__}\)'):
                decode(answer(answer=None))


# --- The id of a held call


def _held_call_text(verb: int, storage: int, definition: bytes, call_id: uuid.UUID) -> str:
    """The text of a held call with one run, as the core writes it (`HeldCallRecord::to_text`)."""
    database = b'sales'
    record = (
        bytes((5, storage, verb))
        + len(database).to_bytes(4, 'big')
        + database
        + call_id.bytes
        + bytes((0,))  # no transaction id of the caller
        + (1).to_bytes(2, 'big')
        + bytes((1,))  # a run in a retention class
        + _RUN.bytes
        + (7).to_bytes(2, 'big')
        + definition
    )
    framed = bytes((1, 8)) + record
    checksum = hashlib.sha256(_CHECKSUM_DOMAIN + framed).digest()[:4]
    return 'dc_' + base64.urlsafe_b64encode(framed + checksum).decode('ascii').rstrip('=')


_CHECKSUM_DOMAIN: Final = b'perennial.text_form.v1\0'
_CALL_ID: Final = uuid.UUID('01900000-0000-7000-8000-00000000000c')
_TASK_DEFINITION: Final = bytes((1,)) + (4).to_bytes(4, 'big') + b'echo'
_SIGNAL_TARGET: Final = bytes((3,))


@pytest.mark.parametrize('storage', [2, 3], ids=['Perennial database', 'app database'])
@pytest.mark.parametrize(
    ('verb', 'definition', 'call_class'),
    [
        (2, _TASK_DEFINITION, perennial.HeldKeyedSend),
        (4, _TASK_DEFINITION, perennial.HeldKeyedBatchSend),
        (13, _SIGNAL_TARGET, perennial.HeldSignal),
    ],
    ids=['send', 'batch', 'signal'],
)
def test_a_held_call_gives_the_id_that_its_text_holds(
    verb: int, definition: bytes, call_class: type[perennial.HeldCall], storage: int
) -> None:
    parsed = perennial.HeldCall.parse(_held_call_text(verb, storage, definition, _CALL_ID))
    assert isinstance(parsed, perennial.Ok), parsed
    call = parsed.value
    assert type(call) is call_class
    assert call.id == _CALL_ID
    again = perennial.HeldCall.parse(call.to_text())
    assert isinstance(again, perennial.Ok) and again.value.id == _CALL_ID


def test_the_id_of_a_held_call_is_read_only() -> None:
    parsed = perennial.HeldCall.parse(_held_call_text(2, 2, _TASK_DEFINITION, _CALL_ID))
    assert isinstance(parsed, perennial.Ok), parsed
    with pytest.raises(AttributeError):
        setattr(parsed.value, 'id', _RUN)
    assert parsed.value.id == _CALL_ID
