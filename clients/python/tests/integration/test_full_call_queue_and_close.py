"""A loop with the most calls in flight refuses a call with a code of its own, and `close()` says what it found."""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import AsyncGenerator
from datetime import timedelta
from typing import Final

import psycopg
import pytest

import perennial

_MOST_CALLS_IN_FLIGHT: Final = 65_536
"""The bound of one event loop (`MAX_CALLS_IN_FLIGHT_PER_LOOP` of the native module)."""

_PATIENCE: Final = timedelta(minutes=5)
"""How long an app waits for a connection: longer than the calls that fill the queue need to start."""

_QUEUE = perennial.Queue('fq_q', priority=1)


@perennial.task(
    'fq_task',
    execution=perennial.Execution.SHARED,
    queue=_QUEUE,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=10),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(7),
)
async def _task(attempt: perennial.AsyncAttempt, number: int) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(number)


_PROGRESS = perennial.PublishedValue('fq_progress', int)


@perennial.task(
    'fq_progress_task',
    execution=perennial.Execution.SHARED,
    queue=_QUEUE,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=60),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(7),
    published=(_PROGRESS,),
)
async def _progress_task(attempt: perennial.AsyncAttempt, number: int) -> perennial.TaskResult[int]:
    await attempt.output.write(b'a chunk')
    await attempt.publish(_PROGRESS, number)
    return perennial.Ok(number)


_DEFINITIONS = perennial.Definitions(tasks=(_task, _progress_task))


def _app(url: str, *, give_up_after: timedelta = timedelta(seconds=30)) -> perennial.AsyncPerennial:
    created = perennial.AsyncPerennial.create(_DEFINITIONS, database=perennial.Database(url=url, acquire_timeout=_PATIENCE), give_up_after=give_up_after)
    assert isinstance(created, perennial.Ok), created
    return created.value


@contextlib.asynccontextmanager
async def _server_that_never_answers() -> AsyncGenerator[str]:
    ended = asyncio.Event()

    async def hold(_reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        await ended.wait()
        writer.close()

    server = await asyncio.start_server(hold, '127.0.0.1', 0)
    try:
        yield f'postgresql://postgres@127.0.0.1:{server.sockets[0].getsockname()[1]}/never_answers?sslmode=disable&connect_timeout=300'
    finally:
        ended.set()
        server.close()


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_call_past_the_bound_of_the_loop_is_refused_and_a_call_in_a_caller_transaction_still_runs(db_url: str) -> None:
    created = await perennial.TestRuntime.create(_DEFINITIONS, url=db_url)
    assert isinstance(created, perennial.Ok), created
    async with created.value as rt, _server_that_never_answers() as silent:
        waiting = _app(silent)
        reads = [asyncio.ensure_future(waiting.queues.state(_QUEUE.name)) for _ in range(_MOST_CALLS_IN_FLIGHT)]
        await asyncio.sleep(0)
        assert not any(read.done() for read in reads)

        refused = await rt.app.send(_task, 1)
        assert isinstance(refused, perennial.NotSent), refused
        assert isinstance(refused.reason, perennial.TransientError), refused
        assert refused.reason.code is perennial.TransientCode.CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED
        assert f'{_MOST_CALLS_IN_FLIGHT} calls in flight' in refused.reason.detail

        async with await psycopg.AsyncConnection.connect(db_url) as conn:
            sent = await rt.app.transaction(conn).now.send(_task, 1)
            assert isinstance(sent, perennial.SentOnCommit), sent
            await conn.commit()

        for read in reads:
            read.cancel()
        await asyncio.gather(*reads, return_exceptions=True)
        later = await rt.app.send(_task, 2)
        assert isinstance(later, perennial.Sent), 'a call after the queue has room again is sent'
        _ = await waiting.close()


@contextlib.asynccontextmanager
async def _full_queue() -> AsyncGenerator[None]:
    """The queue of the running loop is full inside the block."""
    async with _server_that_never_answers() as silent:
        waiting = _app(silent)
        reads = [asyncio.ensure_future(waiting.queues.state(_QUEUE.name)) for _ in range(_MOST_CALLS_IN_FLIGHT)]
        await asyncio.sleep(0)
        try:
            yield
        finally:
            for read in reads:
                read.cancel()
            await asyncio.gather(*reads, return_exceptions=True)
            _ = await waiting.close()


@pytest.mark.integration
@pytest.mark.asyncio
async def test_on_a_full_queue_a_repeat_keeps_its_lost_call_an_outbox_install_is_refused_and_a_body_writes_its_progress(db_url: str) -> None:
    created = await perennial.TestRuntime.create(_DEFINITIONS, url=db_url)
    assert isinstance(created, perennial.Ok), created
    async with created.value as rt:
        rt.lose_next_reply(perennial.CallName.SEND)
        lost = await rt.app.with_give_up_after(timedelta(0)).send(_task, 1)
        assert isinstance(lost, perennial.MaybeSent), lost
        sent = await rt.app.send(_progress_task, 7)
        assert isinstance(sent, perennial.Sent), sent

        async with _full_queue():
            repeated = await rt.app.repeat(lost)
            assert isinstance(repeated, perennial.MaybeSent), 'the lost send can have made its run'
            assert repeated.run.id == lost.run.id

            installed = await rt.app.ops.install_outbox('billing')
            assert isinstance(installed, perennial.OutboxNotInstalled), installed
            assert isinstance(installed.reason, perennial.TransientError), installed
            assert installed.reason.code is perennial.TransientCode.CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED

            idle = await rt.run_until_idle(max_items=200)
            assert isinstance(idle, perennial.Ok), idle

        ended = await rt.app.wait(sent.run, max_wait=timedelta(seconds=30))
        assert isinstance(ended, perennial.Completed), ended
        output = await rt.app.wait_output(sent.run, max_wait=timedelta(seconds=5))
        assert isinstance(output, perennial.OutputRead), output
        assert [chunk.data for chunk in output.chunks] == [b'a chunk']
        progress = await rt.app.wait_published(sent.run, _PROGRESS, max_wait=timedelta(seconds=5))
        assert isinstance(progress, perennial.Seen), progress
        assert progress.value == 7


@pytest.mark.integration
@pytest.mark.asyncio
async def test_close_says_that_the_app_never_connected_and_then_that_it_is_closed(db_url: str) -> None:
    app = _app(db_url)
    assert await app.close() == perennial.NeverConnected()
    assert await app.close() == perennial.AlreadyClosed()


@pytest.mark.integration
@pytest.mark.asyncio
async def test_close_counts_the_writes_that_did_not_end_and_logs_them(db_url: str, caplog: pytest.LogCaptureFixture) -> None:
    created = await perennial.TestRuntime.create(_DEFINITIONS, url=db_url)
    assert isinstance(created, perennial.Ok), created
    async with created.value:
        connected = _app(db_url)
        assert isinstance(await connected.send(_task, 1), perennial.Sent)
        assert await connected.close() == perennial.Closed()

        app = _app(db_url)
        assert isinstance(await app.send(_task, 1), perennial.Sent)
        async with await psycopg.AsyncConnection.connect(db_url) as other:
            await other.execute('LOCK TABLE perennial.perennial_task_runs IN ACCESS EXCLUSIVE MODE')
            send = asyncio.ensure_future(app.send(_task, 2))
            await asyncio.sleep(0.5)
            with caplog.at_level(logging.WARNING, logger='perennial'):
                found = await app.close()
                # The core hands its records to Python on a thread of its own, so the record can come after the answer.
                async with asyncio.timeout(10):
                    while not any('their outcome is unknown' in record.getMessage() for record in caplog.records):
                        await asyncio.sleep(0.01)
            await other.rollback()
        assert found == perennial.ClosedWithWritesUnfinished(unfinished=1)
        _ = await asyncio.gather(send, return_exceptions=True)


async def _until_a_write_waits_for(holder: psycopg.AsyncConnection[tuple[object, ...]], db_url: str) -> None:
    """Returns when a statement of another connection waits for a lock of `holder`."""
    async with await psycopg.AsyncConnection.connect(db_url, autocommit=True) as watch, asyncio.timeout(10):
        while True:
            waits = await watch.execute(
                'SELECT count(*) FROM pg_stat_activity WHERE %s = ANY (pg_blocking_pids(pid))', (holder.info.backend_pid,)
            )
            if await waits.fetchone() != (0,):
                return
            await asyncio.sleep(0.01)


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize('closed_one', ['the app', 'the app of with_give_up_after'])
async def test_close_counts_the_write_of_the_app_that_shares_its_connections(db_url: str, closed_one: str) -> None:
    created = await perennial.TestRuntime.create(_DEFINITIONS, url=db_url)
    assert isinstance(created, perennial.Ok), created
    async with created.value:
        app = _app(db_url)
        quick = app.with_give_up_after(timedelta(0))
        closing, writing = (app, quick) if closed_one == 'the app' else (quick, app)
        assert isinstance(await writing.send(_task, 1), perennial.Sent)
        async with await psycopg.AsyncConnection.connect(db_url) as other:
            await other.execute('LOCK TABLE perennial.perennial_task_runs IN ACCESS EXCLUSIVE MODE')
            send = asyncio.ensure_future(writing.send(_task, 2))
            await _until_a_write_waits_for(other, db_url)
            assert await closing.close() == perennial.ClosedWithWritesUnfinished(unfinished=1)
            assert await writing.close() == perennial.AlreadyClosed()
            await other.rollback()
        _ = await asyncio.gather(send, return_exceptions=True)
