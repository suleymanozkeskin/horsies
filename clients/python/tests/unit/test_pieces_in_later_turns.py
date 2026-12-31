"""The work on a value that a body returned: the bodies that wait for a turn of the loop go before its next piece."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from typing import cast

import pytest

import perennial._core as _core
from perennial.core.pieces import Pieces, in_later_turns


def _work(count: int, seen: list[str]) -> Pieces[str]:
    """Work of `count` pieces: it pauses after each one but the last."""
    for piece in range(1, count + 1):
        seen.append(f'piece {piece}')
        if piece < count:
            yield
    return 'done'


class _Returned:
    """The attempt whose body returned: it counts its progress."""

    def __init__(self) -> None:
        self.steps = 0

    def end_path_step(self) -> None:
        self.steps += 1


def _turns(
    seen: list[str], asked_for: list[_core.CoreAttempt | None]
) -> Callable[[_core.CoreAttempt | None], asyncio.Future[None]]:
    """A queue that gives each turn after two turns of the loop."""

    def later(returned: _core.CoreAttempt | None) -> asyncio.Future[None]:
        asked_for.append(returned)
        loop = asyncio.get_running_loop()
        turn: asyncio.Future[None] = loop.create_future()

        def comes() -> None:
            seen.append('turn')
            turn.set_result(None)

        loop.call_soon(loop.call_soon, comes)
        return turn

    return later


def test_the_next_piece_waits_for_its_turn_and_the_queue_knows_whose_progress_it_counts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen: list[str] = []
    asked_for: list[_core.CoreAttempt | None] = []
    returned = _Returned()
    monkeypatch.setattr(_core, 'later_loop_turn', _turns(seen, asked_for))
    # SAFETY: the driver only calls `end_path_step`, which `_Returned` has.
    attempt = cast('_core.CoreAttempt', returned)
    assert asyncio.run(in_later_turns(_work(3, seen), attempt)) == 'done'
    assert seen == ['piece 1', 'turn', 'piece 2', 'turn', 'piece 3']
    assert asked_for == [attempt, attempt]
    assert returned.steps == 2


def test_work_of_one_piece_asks_for_no_turn(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[str] = []
    asked_for: list[_core.CoreAttempt | None] = []
    monkeypatch.setattr(_core, 'later_loop_turn', _turns(seen, asked_for))
    assert asyncio.run(in_later_turns(_work(1, seen), None)) == 'done'
    assert seen == ['piece 1']
    assert asked_for == []


def test_a_loop_that_no_child_serves_has_no_turns() -> None:
    async def asked() -> asyncio.Future[None] | None:
        return _core.later_loop_turn(None)

    assert asyncio.run(asked()) is None
    seen: list[str] = []
    assert asyncio.run(in_later_turns(_work(3, seen), None)) == 'done'
    assert seen == ['piece 1', 'piece 2', 'piece 3']
