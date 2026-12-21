"""A lost call read back from its text carries the definition of its runs: the name of a task, or the name, version
and form of a workflow. The texts come from real lost replies of the test runtime (`lose_reply_until_give_up`)."""

from __future__ import annotations

import base64
import hashlib
import time
from dataclasses import dataclass
from datetime import timedelta
from typing import Never, cast

import pytest

import horsies

Q = horsies.Queue('lost_parse', priority=1)


class _Refused(horsies.Error, code='LOST_PARSE_REFUSED'):
    reason: str


@horsies.signal('lost_parse.approve', buffer_limit=4)
@dataclass(frozen=True)
class _Approve(horsies.Signal[str]):
    reviewer: str


@horsies.task(
    'lost_parse_echo',
    execution=horsies.Execution.SHARED,
    queue=Q,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=10),
    retry=horsies.Retry.none(),
    retention=horsies.Retention.days(7),
)
async def _echo(attempt: horsies.AsyncAttempt, text: str) -> horsies.TaskResult[str]:
    _ = attempt
    return horsies.Ok(text)


@horsies.task(
    'lost_parse_refuses',
    execution=horsies.Execution.SHARED,
    queue=Q,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=10),
    retry=horsies.Retry.none(),
    retention=horsies.Retention.days(7),
)
async def _refuses(attempt: horsies.AsyncAttempt, text: str) -> horsies.TaskResult[str, _Refused]:
    _ = attempt
    return horsies.Err(_Refused(reason=text))


@horsies.durable_function(
    'lost_parse_flow',
    version=3,
    execution=horsies.Execution.SHARED,
    queue=Q,
    deadline=timedelta(hours=1),
    retention=horsies.Retention.days(7),
    signals=(_Approve,),
)
async def _flow(ctx: horsies.AsyncWorkflowContext, x: int) -> horsies.WorkflowResult[int]:
    _ = ctx
    return horsies.Ok(x)


@horsies.graph(
    'lost_parse_graph',
    version=2,
    execution=horsies.Execution.SHARED,
    queue=Q,
    deadline=timedelta(hours=1),
    retention=horsies.Retention.days(7),
    check_inputs=(1,),
)
def _graph(b: horsies.GraphBuilder, x: int) -> horsies.GraphEnd[str]:
    node = b.task('only', _echo, f'g{x}')
    return b.end(output=node, completes_when=horsies.AllOf(node))


_DEFS = horsies.Definitions(tasks=(_echo, _refuses), workflows=(_flow, _graph))


async def _open_rt(db_url: str) -> horsies.TestRuntime:
    res = await horsies.TestRuntime.create(_DEFS, url=db_url)
    assert isinstance(res, horsies.Ok), f'TestRuntime.create failed: {res}'
    return res.value


_CHECKSUM_DOMAIN = b'horsies.text_form.v1\x00'


def _with_format_version(text: str, version: int) -> str:
    """The same text with another format version in its header and a checksum that matches the new header."""
    prefix, _, body = text.partition('_')
    raw = bytearray(base64.urlsafe_b64decode(body + '=' * (-len(body) % 4)))
    content = bytearray(raw[:-4])
    content[0] = version
    digest = hashlib.sha256(_CHECKSUM_DOMAIN + bytes(content)).digest()[:4]
    return f'{prefix}_' + base64.urlsafe_b64encode(bytes(content) + digest).decode().rstrip('=')


def _lost[T](outcome: object, kind: type[T]) -> T:  # SAFETY: `outcome` is a value of any type (an outcome, a read or a record of the scenario); the function checks its type before it reads it
    assert isinstance(outcome, kind), outcome
    return outcome


def _parsed(text: str) -> object:
    res = horsies.parse_lost_call(text)
    assert isinstance(res, horsies.Ok), res
    return res.value


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_lost_send_reads_back_with_the_name_of_its_task(db_url: str) -> None:
    async with await _open_rt(db_url) as rt:
        rt.lose_reply_until_give_up(horsies.CallName.SEND)
        lost = _lost(await rt.app.send(_echo, 'a'), horsies.MaybeSent)
        text = lost.to_text()

        typed = _echo.parse_lost_send(text)
        assert isinstance(typed, horsies.Ok)
        assert isinstance(typed.value, horsies.MaybeSent)
        assert typed.value.run == lost.run
        assert typed.value.run.task_name == 'lost_parse_echo'

        untyped = _lost(_parsed(text), horsies.MaybeSent)
        assert untyped.run.id == lost.run.id
        assert untyped.run.task_name == 'lost_parse_echo'
        assert untyped.to_text() == text


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_lost_send_of_another_task_is_refused_by_the_typed_parse(db_url: str) -> None:
    async with await _open_rt(db_url) as rt:
        rt.lose_reply_until_give_up(horsies.CallName.SEND)
        lost = _lost(await rt.app.send(_echo, 'a'), horsies.MaybeSent)
        refused = _refuses.parse_lost_send(lost.to_text())
        assert isinstance(refused, horsies.Err)
        assert refused.error.code is horsies.InvalidCallCode.TEXT_OF_ANOTHER_KIND


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_test_runtime_give_up_after_bounds_a_lost_reply(db_url: str) -> None:
    created = await horsies.TestRuntime.create(_DEFS, url=db_url, give_up_after=timedelta(milliseconds=100))
    assert isinstance(created, horsies.Ok), created
    async with created.value as rt:
        rt.lose_reply_until_give_up(horsies.CallName.SEND)
        started = time.monotonic()
        lost = _lost(await rt.app.send(_echo, 'a'), horsies.MaybeSent)
        assert lost.run.task_name == 'lost_parse_echo'
        assert time.monotonic() - started < 3.0


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_lost_send_batch_reads_back_every_run_with_the_name_of_its_task(db_url: str) -> None:
    async with await _open_rt(db_url) as rt:
        rt.lose_reply_until_give_up(horsies.CallName.SEND_BATCH)
        lost = _lost(await rt.app.send_batch(_echo, (horsies.SendItem('a'), horsies.SendItem('b'))), horsies.MaybeBatchSent)
        read = _lost(_parsed(lost.to_text()), horsies.MaybeBatchSent)
        assert [ref.id for ref in read.runs] == [ref.id for ref in lost.runs]
        assert {ref.task_name for ref in read.runs} == {'lost_parse_echo'}


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_lost_start_reads_back_with_the_name_version_and_form_of_its_workflow(db_url: str) -> None:
    async with await _open_rt(db_url) as rt:
        rt.lose_reply_until_give_up(horsies.CallName.START)
        durable = _lost(await rt.app.start(_flow, 1), horsies.MaybeStarted)
        typed = _flow.parse_lost_start(durable.to_text())
        assert isinstance(typed, horsies.Ok) and isinstance(typed.value, horsies.MaybeStarted)
        assert typed.value.run == durable.run
        read = _lost(_parsed(durable.to_text()), horsies.MaybeStarted)
        assert isinstance(read.run, horsies.DurableRunRef)
        assert (read.run.id, read.run.workflow_name, read.run.workflow_version) == (durable.run.id, 'lost_parse_flow', 3)

        rt.lose_reply_until_give_up(horsies.CallName.START)
        graph = _lost(await rt.app.start(_graph, 1), horsies.MaybeStarted)
        read_graph = _lost(_parsed(graph.to_text()), horsies.MaybeStarted)
        assert isinstance(read_graph.run, horsies.GraphRunRef)
        assert (read_graph.run.workflow_name, read_graph.run.workflow_version) == ('lost_parse_graph', 2)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_lost_start_of_another_workflow_is_refused_by_the_typed_parse(db_url: str) -> None:
    async with await _open_rt(db_url) as rt:
        rt.lose_reply_until_give_up(horsies.CallName.START)
        lost = _lost(await rt.app.start(_flow, 1), horsies.MaybeStarted)
        refused = _graph.parse_lost_start(lost.to_text())
        assert isinstance(refused, horsies.Err)
        assert refused.error.code is horsies.InvalidCallCode.TEXT_OF_ANOTHER_KIND


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_lost_start_batch_reads_back_every_run_with_its_workflow(db_url: str) -> None:
    async with await _open_rt(db_url) as rt:
        rt.lose_reply_until_give_up(horsies.CallName.START_BATCH)
        lost = _lost(await rt.app.start_batch(_flow, (horsies.StartItem(1), horsies.StartItem(2))), horsies.MaybeBatchStarted)
        read = _lost(_parsed(lost.to_text()), horsies.MaybeBatchStarted)
        assert [ref.id for ref in read.runs] == [ref.id for ref in lost.runs]
        assert {(ref.workflow_name, ref.workflow_version) for ref in read.runs} == {('lost_parse_flow', 3)}


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_lost_signal_reads_back_as_maybe_signaled(db_url: str) -> None:
    async with await _open_rt(db_url) as rt:
        # SAFETY: `app.start` of the durable function gives a `Started` carrying its durable run ref
        started = cast('horsies.Started[horsies.DurableRunRef[int, int, Never]]', _lost(await rt.app.start(_flow, 1), horsies.Started))
        rt.lose_reply_until_give_up(horsies.CallName.SIGNAL)
        lost = _lost(await rt.app.signal(started.run, _Approve(reviewer='a')), horsies.MaybeSignaled)
        read = _lost(_parsed(lost.to_text()), horsies.MaybeSignaled)
        assert read.to_text() == lost.to_text()


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_lost_rerun_reads_back_with_the_name_of_its_task(db_url: str) -> None:
    async with await _open_rt(db_url) as rt:
        sent = _lost(await rt.app.send(_refuses, 'x'), horsies.Sent)
        assert isinstance((await rt.run_until_idle(max_steps=500)), horsies.Ok)
        rt.lose_reply_until_give_up(horsies.CallName.RERUN)
        lost = _lost(await rt.app.rerun(sent.run, reason='again'), horsies.MaybeRerun)
        read = _lost(_parsed(lost.to_text()), horsies.MaybeRerun)
        assert isinstance(read.run, horsies.TaskRunRef)
        assert (read.run.id, read.run.task_name) == (lost.run.id, 'lost_parse_refuses')


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_lost_call_text_of_an_older_or_newer_format_version_is_refused(db_url: str) -> None:
    async with await _open_rt(db_url) as rt:
        rt.lose_reply_until_give_up(horsies.CallName.SEND)
        lost = _lost(await rt.app.send(_echo, 'a'), horsies.MaybeSent)
        older = horsies.parse_lost_call(_with_format_version(lost.to_text(), 2))
        assert isinstance(older, horsies.Err)
        assert older.error.code is horsies.InvalidCallCode.TEXT_FORM_MALFORMED
        newer = horsies.parse_lost_call(_with_format_version(lost.to_text(), 4))
        assert isinstance(newer, horsies.Err)
        assert newer.error.code is horsies.InvalidCallCode.TEXT_FROM_NEWER_FORMAT
        typed_older = _echo.parse_lost_send(_with_format_version(lost.to_text(), 2))
        assert isinstance(typed_older, horsies.Err)
        assert typed_older.error.code is horsies.InvalidCallCode.TEXT_FORM_MALFORMED


def test_a_text_that_is_not_a_lost_call_is_refused() -> None:
    refused = horsies.parse_lost_call('not a lost call')
    assert isinstance(refused, horsies.Err)
    assert refused.error.code is horsies.InvalidCallCode.TEXT_FORM_MALFORMED
