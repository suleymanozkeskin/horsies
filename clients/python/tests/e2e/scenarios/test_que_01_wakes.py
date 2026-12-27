"""Scenario QUE-01: a queue wake is sent on enqueue and on capacity change, and a live worker claims before its poll."""

from __future__ import annotations

import asyncio
from datetime import timedelta
from typing import Final

import psycopg
import pytest
from psycopg import sql

import perennial
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, wait_until, when_range_open
from tests.e2e.scenarios.helpers_a import STEP_BOUND, live_worker_id, wait_for_end
from tests.e2e.scenarios.helpers_g import database_time
from tests.e2e.scenarios.mix import wait_body_starts
from tests.e2e.scenarios.programs import queue_wakes
from perennial._runs import WORKER_EXIT_CODE_NUMBERS, WorkerExitCode

LOCATOR: Final = 'tests.e2e.scenarios.programs.queue_wakes:app_one_seat'
WAKE_BOUND: Final = timedelta(seconds=3)


def route_channel(url: str) -> str:
    with psycopg.connect(url, autocommit=True) as connection:
        row = connection.execute(
            'SELECT cr.route_id FROM perennial.perennial_claim_routes cr '
            'JOIN perennial.perennial_queues q ON q.queue_id = cr.queue_id '
            'WHERE q.name = %s AND cr.kind = 1 AND cr.execution_mode = 1',
            (queue_wakes.QUEUE.name,),
        ).fetchone()
    assert row is not None, queue_wakes.QUEUE.name
    return f'perennial_route_{int(row[0])}'


def permit_channel(url: str) -> str:
    """The channel that a returned permit of the queue is told on (`perennial_owe_permit_notice`)."""
    with psycopg.connect(url, autocommit=True) as connection:
        row = connection.execute(
            'SELECT queue_id FROM perennial.perennial_queues WHERE name = %s', (queue_wakes.QUEUE.name,)
        ).fetchone()
    assert row is not None, queue_wakes.QUEUE.name
    return f'perennial_permits_queue_{int(row[0])}'


async def wait_task_waiting(app: perennial.AsyncPerennial, run: perennial.AnyTaskRunRef) -> None:
    async def read() -> bool | None:
        state = await app.state(run)
        if isinstance(state, perennial.Found) and isinstance(state.value.state, perennial.TaskRunOpen):
            return True if state.value.state.code is perennial.TaskRunStateCode.WAITING else None
        return None

    await wait_until(read, bound=STEP_BOUND, what='the blocked task waiting for the queue place')


async def next_notification(reader: psycopg.AsyncConnection) -> list[psycopg.Notify]:
    return [notify async for notify in reader.notifies(timeout=WAKE_BOUND.total_seconds(), stop_after=1)]


async def drain_notifications(reader: psycopg.AsyncConnection) -> None:
    async for _ in reader.notifies(timeout=0.3):
        pass


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_que_01_a_send_and_a_freed_place_wake_the_worker_before_the_claim_poll(scenario: Scenario) -> None:
    prog = queue_wakes.program()
    url = scenario.url
    worker = scenario.workers.start(LOCATOR, name='w1')
    async with open_app(prog.definitions, url) as app:
        await live_worker_id(app, worker.pid)
        warmup = await when_range_open(lambda: app.send(prog.quick, queue_wakes.WakeIn(key='warmup')))
        assert isinstance(warmup, perennial.Sent), warmup
        assert await wait_for_end(app, warmup.run, bound=STEP_BOUND) == perennial.Completed(queue_wakes.Woke(key='warmup'))
        await asyncio.sleep(1.0)

        channel = route_channel(url)
        freed_channel = permit_channel(url)
        reader = await psycopg.AsyncConnection.connect(url, autocommit=True)
        try:
            await reader.execute(sql.SQL('LISTEN {}').format(sql.Identifier(channel)))
            await reader.execute(sql.SQL('LISTEN {}').format(sql.Identifier(freed_channel)))
            before = await database_time(app)
            sent = await app.send(prog.quick, queue_wakes.WakeIn(key='sent'))
            # guarantee: O8
            assert isinstance(sent, perennial.Sent), sent
            enqueue_notices = await next_notification(reader)
            starts = await wait_body_starts(url, 'wake_quick', 'sent', 1)
            sent_end = await wait_for_end(app, sent.run, bound=STEP_BOUND)
            assert sent_end == perennial.Completed(queue_wakes.Woke(key='sent')), sent_end
            # guarantee: O8
            assert enqueue_notices and enqueue_notices[0].channel == channel, enqueue_notices
            delay = starts[0].started_at - before
            # guarantee: O8
            assert delay < WAKE_BOUND, (delay, before, starts[0])

            hold = await app.send(prog.hold, queue_wakes.WakeIn(key='hold'))
            assert isinstance(hold, perennial.Sent), hold
            await wait_body_starts(url, 'wake_hold', 'hold', 1)
            blocked = await app.send(prog.quick, queue_wakes.WakeIn(key='blocked'))
            assert isinstance(blocked, perennial.Sent), blocked
            await wait_task_waiting(app, blocked.run)
            await drain_notifications(reader)
            ledger.open_gate(url, queue_wakes.WAKE_GATE)
            capacity_notices = await next_notification(reader)
            hold_end = await wait_for_end(app, hold.run, bound=STEP_BOUND)
            blocked_end = await wait_for_end(app, blocked.run, bound=STEP_BOUND)
            assert hold_end == perennial.Completed(queue_wakes.Woke(key='hold')), hold_end
            assert blocked_end == perennial.Completed(queue_wakes.Woke(key='blocked')), blocked_end
            # guarantee: O8
            assert capacity_notices and capacity_notices[0].channel == freed_channel, capacity_notices
            hold_effect = ledger.effect_times(url, 'wake_hold')['hold']
            blocked_starts = [start for start in ledger.body_starts(url, 'wake_quick') if start.key == 'blocked']
            assert len(blocked_starts) == 1, blocked_starts
            gap = blocked_starts[0].started_at - hold_effect
            # guarantee: O8
            assert gap < WAKE_BOUND, (gap, hold_effect, blocked_starts[0])
        finally:
            await reader.close()

        exit_code = worker.terminate()
        assert exit_code == WORKER_EXIT_CODE_NUMBERS[WorkerExitCode.STOPPED], (exit_code, worker.log_tail())
        assert worker.leaked_children() == [], f'w1 left child processes: {worker.leaked_children()}'
