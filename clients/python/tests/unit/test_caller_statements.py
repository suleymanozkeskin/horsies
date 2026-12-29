"""The statements of a core call on the connection of an async caller: they run in the task of the caller, and none runs
after the caller left the call."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from typing import Final

import pytest

from perennial._reasons import PerennialDefect
from perennial.core.caller_tx import AsyncDriverRunner, run_in_caller_task

type _WireReply = tuple[bool, bytes, bytes]
# SAFETY: the generated stub of `perennial._core` types a statement and its answer this way.
type _BridgeDict = dict[str, object]

_REPLY: Final[_WireReply] = (True, b'meta', b'values')
_BOUND_SECONDS: Final[float] = 5.0


def _statement(name: str) -> _BridgeDict:
    return {'sql': name}


def _core_call(names: list[str], answers: list[_BridgeDict]) -> Callable[[AsyncDriverRunner], asyncio.Future[_WireReply]]:
    """A core call that hands one statement per name to the driver runner, one after the other, and keeps the answers.
    As in the bridge, the call goes on when its future is cancelled."""

    def start(run_statement: AsyncDriverRunner) -> asyncio.Future[_WireReply]:
        reply: asyncio.Future[_WireReply] = asyncio.get_running_loop().create_future()

        async def drive() -> None:
            for name in names:
                answers.append(await run_statement(_statement(name)))
            if not reply.done():
                reply.set_result(_REPLY)

        _drivers.append(asyncio.ensure_future(drive()))
        return reply

    return start


_drivers: list[asyncio.Future[None]] = []


async def _all_answered() -> None:
    """Wait until the core calls of the test ended."""
    drivers = list(_drivers)
    _drivers.clear()
    await asyncio.wait_for(asyncio.gather(*drivers), timeout=_BOUND_SECONDS)


@pytest.mark.asyncio
async def test_each_statement_runs_in_the_task_of_the_caller_and_its_answer_goes_to_the_core() -> None:
    ran: list[tuple[object, asyncio.Task[object] | None]] = []
    answers: list[_BridgeDict] = []

    async def runner(statement: _BridgeDict) -> _BridgeDict:
        ran.append((statement['sql'], asyncio.current_task()))
        await asyncio.sleep(0)
        return {'ok': True, 'affected': len(ran)}

    reply = await run_in_caller_task(runner, _core_call(['first', 'second'], answers))
    await _all_answered()

    assert reply == _REPLY
    assert ran == [('first', asyncio.current_task()), ('second', asyncio.current_task())]
    assert answers == [{'ok': True, 'affected': 1}, {'ok': True, 'affected': 2}]


@pytest.mark.asyncio
async def test_a_cancel_reaches_the_statement_that_runs_and_no_statement_runs_after_it() -> None:
    ran: list[object] = []
    ended: list[str] = []
    answers: list[_BridgeDict] = []
    second_runs = asyncio.Event()

    async def runner(statement: _BridgeDict) -> _BridgeDict:
        ran.append(statement['sql'])
        if statement['sql'] == 'second':
            second_runs.set()
            try:
                await asyncio.sleep(_BOUND_SECONDS)
            except asyncio.CancelledError:
                ended.append('cancelled')
                raise
        return {'ok': True, 'affected': 1}

    call = asyncio.ensure_future(run_in_caller_task(runner, _core_call(['first', 'second', 'third'], answers)))
    await asyncio.wait_for(second_runs.wait(), timeout=_BOUND_SECONDS)
    call.cancel()
    with pytest.raises(asyncio.CancelledError):
        await call
    await _all_answered()

    assert ran == ['first', 'second']
    assert ended == ['cancelled']
    assert [answer['ok'] for answer in answers] == [True, False, False]


@pytest.mark.asyncio
async def test_a_statement_that_the_core_hands_over_after_a_cancel_between_two_statements_does_not_run() -> None:
    ran: list[object] = []
    answers: list[_BridgeDict] = []
    may_hand_over = asyncio.Event()

    async def runner(statement: _BridgeDict) -> _BridgeDict:
        ran.append(statement['sql'])
        return {'ok': True, 'affected': 1}

    def start(run_statement: AsyncDriverRunner) -> asyncio.Future[_WireReply]:
        reply: asyncio.Future[_WireReply] = asyncio.get_running_loop().create_future()

        async def drive() -> None:
            await may_hand_over.wait()
            answers.append(await run_statement(_statement('late')))

        _drivers.append(asyncio.ensure_future(drive()))
        return reply

    call = asyncio.ensure_future(run_in_caller_task(runner, start))
    await asyncio.sleep(0)
    call.cancel()
    with pytest.raises(asyncio.CancelledError):
        await call
    may_hand_over.set()
    await _all_answered()

    assert ran == []
    assert [answer['ok'] for answer in answers] == [False]


def _raises(error: BaseException) -> Callable[[_BridgeDict], Awaitable[_BridgeDict]]:
    async def runner(statement: _BridgeDict) -> _BridgeDict:
        _ = statement
        raise error

    return runner


@pytest.mark.asyncio
async def test_a_defect_of_the_driver_adapter_reaches_the_caller_and_the_core_gets_a_failure() -> None:
    answers: list[_BridgeDict] = []
    with pytest.raises(PerennialDefect, match='no row count'):
        await run_in_caller_task(_raises(PerennialDefect('caller_tx', 'no row count')), _core_call(['first', 'second'], answers))
    await _all_answered()
    assert [(answer['ok'], answer['lost_connection']) for answer in answers] == [(False, True), (False, True)]
