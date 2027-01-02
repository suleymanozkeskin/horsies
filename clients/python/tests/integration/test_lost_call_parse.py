"""A lost call read back from its text carries the definition of its runs: the name of a task, or the name, version
and form of a workflow. The texts come from real lost replies of the test runtime (`lose_reply_until_give_up`)."""

from __future__ import annotations

import base64
import hashlib
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Never, cast

import pytest

import perennial
from tests.conftest import create_temp_database, drop_temp_database
from tests.give_up_bounds import LOST_REPLY_GIVE_UP

Q = perennial.Queue('lost_parse', priority=1)


class _Refused(perennial.Error, code='LOST_PARSE_REFUSED'):
    reason: str


@perennial.signal('lost_parse.approve', buffer_limit=4)
@dataclass(frozen=True)
class _Approve(perennial.Signal[str]):
    reviewer: str


@perennial.task(
    'lost_parse_echo',
    execution=perennial.Execution.SHARED,
    queue=Q,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=10),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(7),
)
async def _echo(attempt: perennial.AsyncAttempt, text: str) -> perennial.TaskResult[str]:
    _ = attempt
    return perennial.Ok(text)


@perennial.task(
    'lost_parse_refuses',
    execution=perennial.Execution.SHARED,
    queue=Q,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=10),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(7),
)
async def _refuses(attempt: perennial.AsyncAttempt, text: str) -> perennial.TaskResult[str, _Refused]:
    _ = attempt
    return perennial.Err(_Refused(reason=text))


@perennial.durable_function(
    'lost_parse_flow',
    version=3,
    execution=perennial.Execution.SHARED,
    queue=Q,
    deadline=perennial.RunDeadline.after(timedelta(hours=1)),
    retention=perennial.Retention.days(7),
    signals=(_Approve,),
)
async def _flow(ctx: perennial.AsyncWorkflowContext, x: int) -> perennial.WorkflowResult[int]:
    _ = ctx
    return perennial.Ok(x)


@perennial.graph(
    'lost_parse_graph',
    version=2,
    execution=perennial.Execution.SHARED,
    queue=Q,
    deadline=perennial.RunDeadline.after(timedelta(hours=1)),
    retention=perennial.Retention.days(7),
    check_inputs=(1,),
)
def _graph(b: perennial.GraphBuilder, x: int) -> perennial.GraphEnd[str]:
    node = b.task('only', _echo, f'g{x}')
    return b.end(output=node, completes_when=perennial.AllOf(node))


_DEFS = perennial.Definitions(tasks=(_echo, _refuses), workflows=(_flow, _graph))


async def _open_rt(db_url: str) -> perennial.TestRuntime:
    res = await perennial.TestRuntime.create(_DEFS, url=db_url, give_up_after=LOST_REPLY_GIVE_UP)
    assert isinstance(res, perennial.Ok), f'TestRuntime.create failed: {res}'
    return res.value


_CHECKSUM_DOMAIN = b'perennial.text_form.v1\x00'


def _with_format_version(text: str, version: int) -> str:
    """The same text with another format version in its header and a checksum that matches the new header."""
    prefix, _, body = text.partition('_')
    raw = bytearray(base64.urlsafe_b64decode(body + '=' * (-len(body) % 4)))
    content = bytearray(raw[:-4])
    content[0] = version
    digest = hashlib.sha256(_CHECKSUM_DOMAIN + bytes(content)).digest()[:4]
    return f'{prefix}_' + base64.urlsafe_b64encode(bytes(content) + digest).decode().rstrip('=')


def _format_version_of(text: str) -> int:
    """The format version in the header of a lost-call text: the first byte behind its prefix."""
    _, _, body = text.partition('_')
    return base64.urlsafe_b64decode(body + '=' * (-len(body) % 4))[0]


def _lost[T](outcome: object, kind: type[T]) -> T:  # SAFETY: `outcome` is a value of any type (an outcome, a read or a record of the scenario); the function checks its type before it reads it
    assert isinstance(outcome, kind), outcome
    return outcome


type _LostWrite = (
    perennial.MaybeSent
    | perennial.MaybeBatchSent
    | perennial.MaybeStarted
    | perennial.MaybeBatchStarted
    | perennial.MaybeSignaled
    | perennial.MaybeRerun
    | perennial.MaybeKeyedSent
    | perennial.MaybeKeyedBatchSent
    | perennial.MaybeKeyedStarted
    | perennial.MaybeKeyedSignaled
    | perennial.MaybeKeyedRerun
)


def _text_of(lost: _LostWrite) -> str:
    """The text of a write whose reply the test runtime lost."""
    # SAFETY: each `Maybe...` of these tests has a lost reply, so it has a text; the class test of `_lost` does not show it.
    return cast('perennial.MaybeSent[object, perennial.LostReply]', lost).to_text()


def _parsed(text: str) -> object:
    res = perennial.parse_lost_call(text)
    assert isinstance(res, perennial.Ok), res
    return res.value


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_lost_send_reads_back_with_the_name_of_its_task(db_url: str) -> None:
    async with await _open_rt(db_url) as rt:
        rt.lose_reply_until_give_up(perennial.CallName.SEND)
        lost = _lost(await rt.app.send(_echo, 'a'), perennial.MaybeSent)
        text = _text_of(lost)

        typed = _echo.parse_lost_send(text)
        assert isinstance(typed, perennial.Ok)
        assert isinstance(typed.value, perennial.MaybeSent)
        assert typed.value.run == lost.run
        assert typed.value.run.task_name == 'lost_parse_echo'

        untyped = _lost(_parsed(text), perennial.MaybeSent)
        assert untyped.run.id == lost.run.id
        assert untyped.run.task_name == 'lost_parse_echo'
        assert _text_of(untyped) == text


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_lost_send_of_another_task_is_refused_by_the_typed_parse(db_url: str) -> None:
    async with await _open_rt(db_url) as rt:
        rt.lose_reply_until_give_up(perennial.CallName.SEND)
        lost = _lost(await rt.app.send(_echo, 'a'), perennial.MaybeSent)
        refused = _refuses.parse_lost_send(_text_of(lost))
        assert isinstance(refused, perennial.Err)
        assert refused.error.code is perennial.InvalidCallCode.TEXT_OF_ANOTHER_DEFINITION


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_test_runtime_give_up_after_bounds_a_lost_reply(db_url: str) -> None:
    created = await perennial.TestRuntime.create(_DEFS, url=db_url, give_up_after=timedelta(milliseconds=100))
    assert isinstance(created, perennial.Ok), created
    async with created.value as rt:
        rt.lose_reply_until_give_up(perennial.CallName.SEND)
        started = time.monotonic()
        lost = _lost(await rt.app.send(_echo, 'a'), perennial.MaybeSent)
        assert lost.run.task_name == 'lost_parse_echo'
        assert time.monotonic() - started < 3.0


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_lost_send_batch_reads_back_every_run_with_the_name_of_its_task(db_url: str) -> None:
    async with await _open_rt(db_url) as rt:
        rt.lose_reply_until_give_up(perennial.CallName.SEND_BATCH)
        lost = _lost(await rt.app.send_batch(_echo, (perennial.SendItem('a'), perennial.SendItem('b'))), perennial.MaybeBatchSent)
        read = _lost(_parsed(_text_of(lost)), perennial.MaybeBatchSent)
        assert [ref.id for ref in read.runs] == [ref.id for ref in lost.runs]
        assert {ref.task_name for ref in read.runs} == {'lost_parse_echo'}


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_lost_start_reads_back_with_the_name_version_and_form_of_its_workflow(db_url: str) -> None:
    async with await _open_rt(db_url) as rt:
        rt.lose_reply_until_give_up(perennial.CallName.START)
        durable = _lost(await rt.app.start(_flow, 1), perennial.MaybeStarted)
        typed = _flow.parse_lost_start(_text_of(durable))
        assert isinstance(typed, perennial.Ok) and isinstance(typed.value, perennial.MaybeStarted)
        assert typed.value.run == durable.run
        read = _lost(_parsed(_text_of(durable)), perennial.MaybeStarted)
        assert isinstance(read.run, perennial.DurableRunRef)
        assert (read.run.id, read.run.workflow_name, read.run.workflow_version) == (durable.run.id, 'lost_parse_flow', 3)

        rt.lose_reply_until_give_up(perennial.CallName.START)
        graph = _lost(await rt.app.start(_graph, 1), perennial.MaybeStarted)
        read_graph = _lost(_parsed(_text_of(graph)), perennial.MaybeStarted)
        assert isinstance(read_graph.run, perennial.GraphRunRef)
        assert (read_graph.run.workflow_name, read_graph.run.workflow_version) == ('lost_parse_graph', 2)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_lost_start_of_another_workflow_is_refused_by_the_typed_parse(db_url: str) -> None:
    async with await _open_rt(db_url) as rt:
        rt.lose_reply_until_give_up(perennial.CallName.START)
        lost = _lost(await rt.app.start(_flow, 1), perennial.MaybeStarted)
        refused = _graph.parse_lost_start(_text_of(lost))
        assert isinstance(refused, perennial.Err)
        assert refused.error.code is perennial.InvalidCallCode.TEXT_OF_ANOTHER_DEFINITION


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_lost_start_batch_reads_back_every_run_with_its_workflow(db_url: str) -> None:
    async with await _open_rt(db_url) as rt:
        rt.lose_reply_until_give_up(perennial.CallName.START_BATCH)
        lost = _lost(await rt.app.start_batch(_flow, (perennial.StartItem(1), perennial.StartItem(2))), perennial.MaybeBatchStarted)
        read = _lost(_parsed(_text_of(lost)), perennial.MaybeBatchStarted)
        assert [ref.id for ref in read.runs] == [ref.id for ref in lost.runs]
        assert {(ref.workflow_name, ref.workflow_version) for ref in read.runs} == {('lost_parse_flow', 3)}


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_lost_signal_reads_back_as_maybe_signaled(db_url: str) -> None:
    async with await _open_rt(db_url) as rt:
        # SAFETY: `app.start` of the durable function gives a `Started` carrying its durable run ref
        started = cast('perennial.Started[perennial.DurableRunRef[int, int, Never]]', _lost(await rt.app.start(_flow, 1), perennial.Started))
        rt.lose_reply_until_give_up(perennial.CallName.SIGNAL)
        lost = _lost(await rt.app.signal(started.run, _Approve(reviewer='a')), perennial.MaybeSignaled)
        read = _lost(_parsed(_text_of(lost)), perennial.MaybeSignaled)
        assert _text_of(read) == _text_of(lost)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_lost_rerun_reads_back_with_the_name_of_its_task(db_url: str) -> None:
    async with await _open_rt(db_url) as rt:
        sent = _lost(await rt.app.send(_refuses, 'x'), perennial.Sent)
        assert isinstance((await rt.run_until_idle(max_items=500)), perennial.Ok)
        rt.lose_reply_until_give_up(perennial.CallName.RERUN)
        lost = _lost(await rt.app.rerun(sent.run, reason='again'), perennial.MaybeRerun)
        read = _lost(_parsed(_text_of(lost)), perennial.MaybeRerun)
        assert isinstance(read.run, perennial.TaskRunRef)
        assert (read.run.id, read.run.task_name) == (lost.run.id, 'lost_parse_refuses')


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_repeat_of_a_committed_call_answers_what_the_first_call_answered(db_url: str) -> None:
    """The first call committed and its reply was lost. No key named an earlier run, so no `already_...` fact is true:
    neither for the lost outcome itself nor for the one that its text gives back."""
    async with await _open_rt(db_url) as rt:
        failed = _lost(await rt.app.send(_refuses, 'x'), perennial.Sent)
        assert isinstance(await rt.run_until_idle(max_items=500), perennial.Ok)
        # SAFETY: `app.start` of the durable function gives a `Started` carrying its durable run ref
        stopped = cast('perennial.Started[perennial.DurableRunRef[int, int, Never]]', _lost(await rt.app.start(_flow, 1), perennial.Started))
        cancelled = await rt.app.cancel(stopped.run, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='a source to rerun')
        assert isinstance(cancelled, perennial.Applied), cancelled
        assert isinstance(await rt.run_until_idle(max_items=500), perennial.Ok)

        calls: list[tuple[perennial.CallName, Callable[[], Awaitable[object]]]] = [
            (perennial.CallName.SEND, lambda: rt.app.send(_echo, 'a')),
            (perennial.CallName.SEND_BATCH, lambda: rt.app.send_batch(_echo, (perennial.SendItem('a'), perennial.SendItem('b')))),
            (perennial.CallName.START, lambda: rt.app.start(_flow, 1)),
            (perennial.CallName.START_BATCH, lambda: rt.app.start_batch(_graph, (perennial.StartItem(1), perennial.StartItem(2)))),
            (perennial.CallName.RERUN, lambda: rt.app.rerun(failed.run, reason='again')),
            (perennial.CallName.RERUN, lambda: rt.app.rerun(stopped.run, reason='again')),
        ]
        # SAFETY: `repeat` has one overload for each `Maybe...`; the loop holds each of them
        repeat = cast('Callable[[object], Awaitable[object]]', rt.app.repeat)
        for call, write in calls:
            rt.lose_reply_until_give_up(call)
            # SAFETY: a lost reply of an unkeyed write gives the `Maybe...` of its verb, which has `to_text` and which `app.repeat` takes
            lost = cast('Any', await write())
            for maybe in (lost, _parsed(lost.to_text())):
                repaired = await repeat(maybe)
                made = (perennial.Sent, perennial.BatchSent, perennial.Started, perennial.BatchStarted, perennial.Rerun)
                assert isinstance(repaired, made), (call, repaired)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_typed_parse_call_reads_the_text_with_its_key_and_refuses_the_text_of_the_other_kind(db_url: str) -> None:
    key = perennial.Once.forever('lost-parse-keyed')
    async with await _open_rt(db_url) as rt:
        rt.lose_reply_until_give_up(perennial.CallName.SEND)
        sent = _text_of(_lost(await rt.app.send(_echo, 'x'), perennial.MaybeSent))
        rt.lose_reply_until_give_up(perennial.CallName.SEND)
        keyed_sent = _text_of(_lost(await rt.app.send_keyed(_echo, 'x', key=key), perennial.MaybeKeyedSent))
        rt.lose_reply_until_give_up(perennial.CallName.START)
        started = _text_of(_lost(await rt.app.start(_flow, 1), perennial.MaybeStarted))
        rt.lose_reply_until_give_up(perennial.CallName.START)
        keyed_started = _text_of(_lost(await rt.app.start_keyed(_flow, 1, key=key), perennial.MaybeKeyedStarted))
    for refused in (
        _echo.parse_lost_send(keyed_sent),
        _echo.parse_lost_keyed_send(sent),
        _flow.parse_lost_start(keyed_started),
        _flow.parse_lost_keyed_start(started),
    ):
        assert isinstance(refused, perennial.Err), refused
        assert refused.error.code is perennial.InvalidCallCode.TEXT_OF_ANOTHER_KIND
    for read, maybe in (
        (_echo.parse_lost_keyed_send(keyed_sent), perennial.MaybeKeyedSent),
        (_flow.parse_lost_keyed_start(keyed_started), perennial.MaybeKeyedStarted),
        (perennial.parse_lost_call(keyed_sent), perennial.MaybeKeyedSent),
        (perennial.parse_lost_call(keyed_started), perennial.MaybeKeyedStarted),
        (perennial.parse_lost_call(sent), perennial.MaybeSent),
        (perennial.parse_lost_call(started), perennial.MaybeStarted),
    ):
        assert isinstance(read, perennial.Ok), read
        assert isinstance(read.value, maybe), read


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_repeat_of_a_keyed_call_whose_key_another_run_has_gives_that_run(db_url: str) -> None:
    """The lost call met the run of an equal call. Its repeat gives that run, for the lost outcome and for its text."""
    key = perennial.Once.forever('lost-parse-replay')
    async with await _open_rt(db_url) as rt:
        first = _lost(await rt.app.send_keyed(_echo, 'x', key=key), perennial.Sent).run
        rt.lose_reply_until_give_up(perennial.CallName.SEND)
        lost = await rt.app.send_keyed(_echo, 'x', key=key)
        assert isinstance(lost, perennial.MaybeKeyedSent) and isinstance(lost.reason, perennial.LostReply), lost
        parsed = _echo.parse_lost_keyed_send(lost.to_text())
        assert isinstance(parsed, perennial.Ok), parsed
        for repeated in (await rt.app.repeat(lost), await rt.app.repeat(parsed.value)):
            assert _lost(repeated, perennial.AlreadySent).run == first

        first_start = _lost(await rt.app.start_keyed(_flow, 1, key=key), perennial.Started).run
        rt.lose_reply_until_give_up(perennial.CallName.START)
        lost_start = await rt.app.start_keyed(_flow, 1, key=key)
        assert isinstance(lost_start, perennial.MaybeKeyedStarted) and isinstance(lost_start.reason, perennial.LostReply), lost_start
        parsed_start = _flow.parse_lost_keyed_start(lost_start.to_text())
        assert isinstance(parsed_start, perennial.Ok), parsed_start
        for restarted in (await rt.app.repeat(lost_start), await rt.app.repeat(parsed_start.value)):
            assert _lost(restarted, perennial.AlreadyStarted).run == first_start


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_repeat_of_a_keyed_call_whose_key_a_run_with_another_input_has_is_a_key_conflict(db_url: str) -> None:
    key = perennial.Once.forever('lost-parse-conflict')
    other_admin, other_name, other_url = create_temp_database()
    try:
        async with await _open_rt(other_url) as other_rt:
            other_rt.lose_reply_until_give_up(perennial.CallName.SEND)
            lost = await other_rt.app.send_keyed(_echo, 'another input', key=key)
            assert isinstance(lost, perennial.MaybeKeyedSent) and isinstance(lost.reason, perennial.LostReply), lost

            other_rt.lose_reply_until_give_up(perennial.CallName.SEND_BATCH)
            batch = await other_rt.app.send_batch_keyed(_echo, (perennial.KeyedSendItem('another input', key=key),))
            assert isinstance(batch, perennial.MaybeKeyedBatchSent) and isinstance(batch.reason, perennial.LostReply), batch
    finally:
        drop_temp_database(other_admin, other_name)

    async with await _open_rt(db_url) as rt:
        first = _lost(await rt.app.send_keyed(_echo, 'x', key=key), perennial.Sent).run
        parsed = _echo.parse_lost_keyed_send(lost.to_text())
        assert isinstance(parsed, perennial.Ok), parsed

        # Inside the 5-minute clock-skew window, the repeat stays MaybeKeyedSent with KeyConflict.
        early = await rt.app.repeat(lost)
        assert isinstance(early, perennial.MaybeKeyedSent) and isinstance(early.reason, perennial.LostReply), early
        assert isinstance(early.reason.why, perennial.RepeatRefusedFirstMayArrive)
        assert early.reason.why.refusal == 'KEY_CONFLICT'

        # Past the 5-minute clock-skew window, the first copy can no longer arrive: KeyConflict is final.
        assert isinstance(await rt.clock.advance(timedelta(minutes=6)), perennial.Ok)
        for repeated in (await rt.app.repeat(lost), await rt.app.repeat(parsed.value)):
            assert _lost(repeated, perennial.KeyConflict).run == first

        refused = _lost(await rt.app.repeat(batch), perennial.NotSent)
        assert isinstance(refused.reason, perennial.BatchItemKeyConflict), refused
        assert refused.reason.item == 0


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_repeat_of_a_keyed_batch_a_keyed_rerun_and_a_signal_with_a_dedup_key(db_url: str) -> None:
    key, other = perennial.Once.forever('lost-parse-first'), perennial.Once.forever('lost-parse-second')
    async with await _open_rt(db_url) as rt:
        first = _lost(await rt.app.send_keyed(_echo, 'x', key=key), perennial.Sent).run
        rt.lose_reply_until_give_up(perennial.CallName.SEND_BATCH)
        items = (perennial.KeyedSendItem('x', key=key), perennial.KeyedSendItem('x', key=other))
        batch = _lost(await rt.app.send_batch_keyed(_echo, items), perennial.MaybeKeyedBatchSent)
        parsed_batch = _lost(_parsed(_text_of(batch)), perennial.MaybeKeyedBatchSent)
        # SAFETY: a parsed lost call has a lost reply; the class test of `_lost` does not show it
        typed_batch = cast('perennial.MaybeKeyedBatchSent[perennial.AnyTaskRunRef, perennial.LostReplyCallAgain]', parsed_batch)
        repeated = _lost(await rt.app.repeat(typed_batch), perennial.KeyedBatchSent)
        assert [type(answer) for answer in repeated.answers] == [perennial.AlreadySent, perennial.Sent]
        assert [answer.run.id for answer in repeated.answers] == [first.id, batch.runs[1].id]

        assert isinstance(await rt.run_until_idle(max_items=500), perennial.Ok)
        failed = _lost(await rt.app.send(_refuses, 'x'), perennial.Sent).run
        assert isinstance(await rt.run_until_idle(max_items=500), perennial.Ok)
        made = _lost(await rt.app.rerun_keyed(failed, reason='again', key=key), perennial.Rerun).run
        rt.lose_reply_until_give_up(perennial.CallName.RERUN)
        rerun = _lost(await rt.app.rerun_keyed(failed, reason='again', key=key), perennial.MaybeKeyedRerun)
        parsed_rerun = _lost(_parsed(_text_of(rerun)), perennial.MaybeKeyedRerun)
        # SAFETY: a parsed lost call has a lost reply; the class test of `_lost` does not show it
        typed_rerun = cast('perennial.MaybeKeyedRerun[perennial.AnyTaskRunRef, perennial.LostReplyCallAgain]', parsed_rerun)
        assert _lost(await rt.app.repeat(typed_rerun), perennial.AlreadyRerun).run.id == made.id

        # SAFETY: `app.start` of the durable function gives a `Started` carrying its durable run ref
        target = cast('perennial.Started[perennial.DurableRunRef[int, int, Never]]', _lost(await rt.app.start(_flow, 2), perennial.Started))
        rt.lose_reply_until_give_up(perennial.CallName.SIGNAL)
        signal = _lost(await rt.app.signal(target.run, _Approve('ada'), dedup_key='lost-parse-dedup'), perennial.MaybeKeyedSignaled)
        parsed_signal = _lost(_parsed(_text_of(signal)), perennial.MaybeKeyedSignaled)
        # SAFETY: a parsed lost call has a lost reply; the class test of `_lost` does not show it
        assert isinstance(await rt.app.repeat(cast('Any', parsed_signal)), perennial.Signaled)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_lost_call_text_of_an_older_or_newer_format_version_is_refused(db_url: str) -> None:
    async with await _open_rt(db_url) as rt:
        rt.lose_reply_until_give_up(perennial.CallName.SEND)
        lost = _lost(await rt.app.send(_echo, 'a'), perennial.MaybeSent)
        # The versions on both sides of the one that this core writes: the test names no version number, so a
        # raise of the format version does not change it.
        current = _format_version_of(_text_of(lost))
        older = perennial.parse_lost_call(_with_format_version(_text_of(lost), current - 1))
        assert isinstance(older, perennial.Err)
        assert older.error.code is perennial.InvalidCallCode.TEXT_FORM_MALFORMED
        newer = perennial.parse_lost_call(_with_format_version(_text_of(lost), current + 1))
        assert isinstance(newer, perennial.Err)
        assert newer.error.code is perennial.InvalidCallCode.TEXT_FROM_NEWER_FORMAT
        typed_older = _echo.parse_lost_send(_with_format_version(_text_of(lost), current - 1))
        assert isinstance(typed_older, perennial.Err)
        assert typed_older.error.code is perennial.InvalidCallCode.TEXT_FORM_MALFORMED


def test_a_text_that_is_not_a_lost_call_is_refused() -> None:
    refused = perennial.parse_lost_call('not a lost call')
    assert isinstance(refused, perennial.Err)
    assert refused.error.code is perennial.InvalidCallCode.TEXT_FORM_MALFORMED
