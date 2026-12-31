"""The work on a value that a body returned: the bodies that wait for a turn of the loop go before its next piece."""

from __future__ import annotations

import asyncio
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


class _TurnAfter:
    """A turn that comes when the loop has turned `turns` times."""

    def __init__(self, turns: int, seen: list[str]) -> None:
        self._left = turns
        self._seen = seen

    @property
    def came(self) -> bool:
        self._left -= 1
        self._seen.append('turn')
        return self._left <= 0


def test_the_next_piece_waits_for_its_turn_and_each_turn_of_the_loop_counts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen: list[str] = []
    returned = _Returned()
    monkeypatch.setattr(_core, 'later_loop_turn', lambda: _TurnAfter(3, seen))
    # SAFETY: the driver only calls `end_path_step`, which `_Returned` has.
    attempt = cast('_core.CoreAttempt', returned)
    assert asyncio.run(in_later_turns(_work(3, seen), attempt)) == 'done'
    turns = ['turn', 'turn', 'turn']
    assert seen == ['piece 1', *turns, 'piece 2', *turns, 'piece 3']
    assert returned.steps == 6


def test_work_of_one_piece_asks_for_no_turn(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[str] = []
    monkeypatch.setattr(_core, 'later_loop_turn', lambda: _TurnAfter(3, seen))
    assert asyncio.run(in_later_turns(_work(1, seen), None)) == 'done'
    assert seen == ['piece 1']


def test_a_loop_that_no_child_serves_has_no_turns() -> None:
    async def asked() -> _core.LoopTurnWait | None:
        return _core.later_loop_turn()

    assert asyncio.run(asked()) is None
    seen: list[str] = []
    assert asyncio.run(in_later_turns(_work(3, seen), None)) == 'done'
    assert seen == ['piece 1', 'piece 2', 'piece 3']
