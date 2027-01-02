# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario FLT-11: a loss of the database at each boundary of the end write of an attempt.

Each test asserts from the side of the database where the loss fell, and then one of two ends: the result of the body is
stored once and there is no further attempt, or the attempt ended as lost and the next attempt gives the result."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncGenerator
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final

import psycopg
import pytest

import perennial
from perennial._runs import WORKER_EXIT_CODE_NUMBERS, WorkerExitCode
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import WorkerProcess, live_worker_id, open_app, wait_until
from tests.e2e.scenarios.helpers_a import RECOVERY_BOUND, STEP_BOUND, wait_for_end
from tests.e2e.scenarios.mix import send_task, wait_body_starts
from tests.e2e.scenarios.programs.end_write_losses import Program, WriteIn, Written, program, write_gate
from tests.e2e.scenarios.worker_outage import CommitAnswer, WorkerOutage
from tests.ss_support import uuid_of

LOCATOR: Final = 'tests.e2e.scenarios.programs.end_write_losses'
KEY: Final = 'w'
END_FUNCTION: Final = 'perennial_end_task_run_batch'
"""The SQL function that a worker calls for the end of an attempt, and the recovery for the end of a lost one."""

@dataclass(frozen=True)
class Return:
    """When the database comes back after the cut, and the attempt whose result the run must have (None: either one)."""

    after_the_cut: timedelta
    must_give: int | None


RETURNS: Final = [
    pytest.param(Return(timedelta(seconds=seconds), must_give), id=f'{seconds}s')
    for seconds, must_give in ((0.5, 1), (1.6, None), (2.0, None), (2.3, None), (2.6, None), (3.0, None), (4.0, 2))
]
"""The worker stops itself `SELF_STOP_AFTER` (3 s) after its last beat, and that beat is up to one beat interval (1 s) older than
the cut: so between 2 s and 3 s after the cut. The first and the last time are outside of this, so each side is reached."""

type WriteRun = perennial.TaskRunRef[WriteIn, Written, Any]


@contextlib.asynccontextmanager
async def holding_queue_row(url: str, run: WriteRun) -> AsyncGenerator[None]:
    """Hold the queue row of `run` until the block ends, so an end of its attempt waits inside the server."""
    async with await psycopg.AsyncConnection.connect(url) as connection:
        await connection.execute("SET LOCAL idle_in_transaction_session_timeout = '0'")
        cursor = await connection.execute(
            'SELECT 1 FROM perennial.perennial_attempt_queue WHERE task_run_id = %s FOR UPDATE', (uuid_of(run),)
        )
        assert await cursor.fetchone() is not None, f'{run.id} has no queue row: its end committed already'
        yield


async def end_statements_waiting(url: str) -> set[int]:
    """The backends that are inside the end of an attempt and wait for a lock."""
    async with await psycopg.AsyncConnection.connect(url, autocommit=True) as connection:
        cursor = await connection.execute(
            "SELECT pid FROM pg_stat_activity WHERE datname = current_database() AND state = 'active'"
            " AND wait_event_type = 'Lock' AND position(%s IN query) > 0",
            (END_FUNCTION,),
        )
        return {int(row[0]) for row in await cursor.fetchall()}


async def until_end_statements_wait(url: str, count: int) -> set[int]:
    async def read() -> set[int] | None:
        waiting = await end_statements_waiting(url)
        return waiting if len(waiting) >= count else None

    return await wait_until(read, bound=STEP_BOUND, what=f'{count} end statements that wait inside the server')


async def end_rows(url: str, run: WriteRun) -> int:
    async with await psycopg.AsyncConnection.connect(url, autocommit=True) as connection:
        cursor = await connection.execute(
            'SELECT count(*) FROM perennial.perennial_task_run_ends WHERE task_run_id = %s', (uuid_of(run),)
        )
        row = await cursor.fetchone()
    assert row is not None
    return int(row[0])


async def send_and_stand_at_gate(app: perennial.AsyncPerennial, url: str, prog: Program, key: str = KEY) -> WriteRun:
    run = await send_task(app, prog.write, WriteIn(key=key))
    await wait_body_starts(url, 'write', key, 1)
    return run


async def check_result_stored_once(app: perennial.AsyncPerennial, url: str, run: WriteRun, key: str = KEY) -> None:
    """The result of the first body is the end of the run: one attempt, one end row, one body start."""
    assert await wait_for_end(app, run, bound=STEP_BOUND) == perennial.Completed(Written(key=key, attempt=1))
    (attempt,) = await inv.attempts(app, run)
    assert isinstance(attempt, perennial.AttemptEnded) and isinstance(attempt.end, perennial.AttemptCompleted), attempt
    assert await end_rows(url, run) == 1
    assert len([start for start in ledger.body_starts(url, 'write') if start.key == key]) == 1


async def check_lost_then_retried(app: perennial.AsyncPerennial, url: str, run: WriteRun, key: str = KEY) -> None:
    """The first attempt ended as lost with no result, and the second one gave the result of the run."""
    assert await wait_for_end(app, run, bound=RECOVERY_BOUND) == perennial.Completed(Written(key=key, attempt=2))
    first, second = await inv.attempts(app, run)
    assert isinstance(first, perennial.AttemptEnded) and isinstance(first.end, perennial.AttemptEndedByEngine), first
    assert first.end.code is perennial.BuiltInCode.ATTEMPT_LOST_WITH_WORKER, first
    assert first.end.ended_by is perennial.EndedBy.RECOVERY, first
    assert isinstance(second, perennial.AttemptEnded) and isinstance(second.end, perennial.AttemptCompleted), second
    assert await end_rows(url, run) == 1
    assert len([start for start in ledger.body_starts(url, 'write') if start.key == key]) == 2


async def check_the_permit_is_free(app: perennial.AsyncPerennial, url: str, prog: Program) -> None:
    """The queue has the cap 1: a new run completes only when the ends before it gave their permit back."""
    ledger.open_gate(url, write_gate('after', 1))
    after = await send_task(app, prog.write, WriteIn(key='after'))
    assert await wait_for_end(app, after, bound=STEP_BOUND) == perennial.Completed(Written(key='after', attempt=1))
    await inv.check_no_stuck_run(app)


def exit_code_of(worker: WorkerProcess) -> int | None:
    return worker.process.poll()


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_flt_11_an_end_sent_again_beside_its_first_statement_that_still_runs_is_stored_once(scenario: Scenario) -> None:
    """The connection dies while the server is still inside the end statement. The worker sends the end again, so two
    statements of one end stand in the server at once, and both go on."""
    prog = program()
    outage = WorkerOutage(scenario.url)
    try:
        worker = scenario.workers.start(f'{LOCATOR}:app_patient', name='w1', env={'DATABASE_URL': outage.url})
        async with open_app(prog.definitions, scenario.url) as app:
            await live_worker_id(app, worker.pid)
            run = await send_and_stand_at_gate(app, scenario.url, prog)
            async with holding_queue_row(scenario.url, run):
                ledger.open_gate(scenario.url, write_gate(KEY, 1))
                first = await until_end_statements_wait(scenario.url, 1)
                outage.begin()
                assert first <= await end_statements_waiting(scenario.url), 'the first statement ended with its connection'
                outage.end()
                both = await until_end_statements_wait(scenario.url, 2)
                assert first < both, (first, both)
                assert await end_rows(scenario.url, run) == 0
            await check_result_stored_once(app, scenario.url, run)
            await check_the_permit_is_free(app, scenario.url, prog)
        assert worker.terminate() == WORKER_EXIT_CODE_NUMBERS[WorkerExitCode.STOPPED], worker.log_tail()
    finally:
        outage.close()


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_flt_11_an_end_whose_answer_is_lost_twice_is_stored_once(scenario: Scenario) -> None:
    """The end commits and its answer is lost. The worker reaches the database again and repeats the end, and the answer to the
    repeat is lost too."""
    prog = program()
    outage = WorkerOutage(scenario.url)
    first_end = outage.watch_commit(END_FUNCTION, CommitAnswer.LOST)
    try:
        worker = scenario.workers.start(f'{LOCATOR}:app_patient', name='w1', env={'DATABASE_URL': outage.url})
        async with open_app(prog.definitions, scenario.url) as app:
            await live_worker_id(app, worker.pid)
            run = await send_and_stand_at_gate(app, scenario.url, prog)
            ledger.open_gate(scenario.url, write_gate(KEY, 1))
            await first_end.wait(bound=STEP_BOUND)
            assert await end_rows(scenario.url, run) == 1, 'the end was not committed when its answer was lost'
            stored = await inv.attempts(app, run)

            for answer in (CommitAnswer.LOST, CommitAnswer.FORWARDED):
                repeat = outage.watch_commit(END_FUNCTION, answer)
                outage.end()
                await repeat.wait(bound=STEP_BOUND)
                assert await inv.attempts(app, run) == stored, f'the repeat with the answer {answer.name} changed the attempt'

            await check_result_stored_once(app, scenario.url, run)
            await check_the_permit_is_free(app, scenario.url, prog)
        assert worker.terminate() == WORKER_EXIT_CODE_NUMBERS[WorkerExitCode.STOPPED], worker.log_tail()
    finally:
        outage.close()


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('case', RETURNS)
async def test_flt_11_a_database_that_comes_back_around_the_self_stop_gives_one_of_the_two_ends(
    scenario: Scenario, case: Return
) -> None:
    """The worker holds the end of a body and cannot send it. The database comes back around the time at which the worker stops
    itself. Either the end is stored, or the worker is gone and a second worker runs the task again; never both."""
    prog = program()
    outage = WorkerOutage(scenario.url)
    try:
        worker = scenario.workers.start(f'{LOCATOR}:app_short', name='w1', env={'DATABASE_URL': outage.url})
        async with open_app(prog.definitions, scenario.url) as app:
            await live_worker_id(app, worker.pid)
            run = await send_and_stand_at_gate(app, scenario.url, prog)
            ledger.open_gate(scenario.url, write_gate(KEY, 2))
            async with holding_queue_row(scenario.url, run):
                ledger.open_gate(scenario.url, write_gate(KEY, 1))
                (sent,) = await until_end_statements_wait(scenario.url, 1)
                outage.begin()
                async with await psycopg.AsyncConnection.connect(scenario.url, autocommit=True) as connection:
                    # The statement that the server still has must not store the end later: the worker alone holds it now.
                    await connection.execute('SELECT pg_terminate_backend(%s, 5000)', (sent,))
                assert await end_rows(scenario.url, run) == 0
            await asyncio.sleep(case.after_the_cut.total_seconds())
            outage.end()
            scenario.workers.start(f'{LOCATOR}:app_short', name='w2')

            end = await wait_for_end(app, run, bound=RECOVERY_BOUND)
            match end:
                case perennial.Completed(value=Written(attempt=1)):
                    await check_result_stored_once(app, scenario.url, run)
                case perennial.Completed(value=Written(attempt=2)):
                    await check_lost_then_retried(app, scenario.url, run)
                    stopped = WORKER_EXIT_CODE_NUMBERS[WorkerExitCode.SELF_STOPPED_BY_LIVENESS]
                    assert exit_code_of(worker) == stopped, (exit_code_of(worker), worker.log_tail())
                case _:
                    raise AssertionError(f'the run ended in a third way: {end}')
            assert case.must_give in (None, end.value.attempt), f'{case}: {end}, worker {exit_code_of(worker)}'
            print(f'the database came back {case.after_the_cut.total_seconds()} s after the cut: {end}, worker {exit_code_of(worker)}')
            await check_the_permit_is_free(app, scenario.url, prog)
    finally:
        outage.close()


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_flt_11_a_recovery_that_loses_the_answer_to_its_own_write_ends_the_lost_attempt_once(scenario: Scenario) -> None:
    """The worker is killed in its body. The recovering worker commits the end of the lost attempt and loses the answer."""
    prog = program()
    outage = WorkerOutage(scenario.url)
    try:
        killed = scenario.workers.start(f'{LOCATOR}:app_short', name='w1')
        async with open_app(prog.definitions, scenario.url) as app:
            await live_worker_id(app, killed.pid)
            run = await send_and_stand_at_gate(app, scenario.url, prog)
            ledger.open_gate(scenario.url, write_gate(KEY, 2))
            recovery_end = outage.watch_commit(END_FUNCTION, CommitAnswer.LOST)
            recovering = scenario.workers.start(f'{LOCATOR}:app_patient', name='w2', env={'DATABASE_URL': outage.url})
            await live_worker_id(app, recovering.pid)
            killed.kill_tree()

            await recovery_end.wait(bound=RECOVERY_BOUND)
            first = (await inv.attempts(app, run))[0]
            assert isinstance(first, perennial.AttemptEnded) and isinstance(first.end, perennial.AttemptEndedByEngine), first
            assert first.end.ended_by is perennial.EndedBy.RECOVERY, f'the watched write was not the one of the recovery: {first}'
            assert exit_code_of(recovering) is None, recovering.log_tail()
            outage.end()

            await check_lost_then_retried(app, scenario.url, run)
            assert (await inv.attempts(app, run))[0] == first, 'the recovery changed the end that it had committed'
            await check_the_permit_is_free(app, scenario.url, prog)
        assert recovering.terminate() == WORKER_EXIT_CODE_NUMBERS[WorkerExitCode.STOPPED], recovering.log_tail()
    finally:
        outage.close()
