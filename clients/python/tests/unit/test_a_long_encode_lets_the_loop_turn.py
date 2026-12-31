"""The encode of a returned value, its read back and the decode of an input let the event loop turn, and a run whose body returned
shows progress to the core meanwhile."""

from __future__ import annotations

import asyncio
import time
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from types import SimpleNamespace
from typing import Any, cast

import pytest

import perennial._core as native
from perennial import Ok
from perennial.core import pieces
from perennial.core.compile import wrap_task_body

ROW_TIME = 0.001
ROWS = 400
"""At least 0.4 s in one step."""
LONGEST_STEP = 0.2
"""Seconds. A piece ends at the first look at the clock after 5 ms, and a look comes every 16 rows: 16 ms of slow rows."""


@dataclass(frozen=True)
class SlowRow:
    label: str

    def __getattribute__(self, name: str) -> object:  # SAFETY: the signature of `object.__getattribute__`
        if name == 'label':
            time.sleep(ROW_TIME)
        return object.__getattribute__(self, name)

    def __post_init__(self) -> None:
        time.sleep(ROW_TIME)


async def _longest_step_beside(work: Awaitable[object]) -> tuple[float, object]:  # SAFETY: the test compares the end that the runner gives
    """The longest time that the loop did not turn while `work` ran, and what `work` gave."""
    longest, ended = 0.0, False

    async def ticks() -> None:
        nonlocal longest
        last = time.perf_counter()
        while not ended:
            await asyncio.sleep(0)
            now = time.perf_counter()
            longest, last = max(longest, now - last), now

    ticking = asyncio.create_task(ticks())
    await asyncio.sleep(0)
    end = await work
    ended = True
    await ticking
    return longest, end


def _attempt(steps: list[int]) -> SimpleNamespace:
    return SimpleNamespace(
        task_run_id=str(uuid.uuid4()), task_name='long_encode', attempt=1, worker_id=None, operation_key='key', fencing_token=1,
        origin=None, root_origin=None, retention_class_id=1, enter_end_path=lambda: 'ENTERED', end_path_step=lambda: steps.append(1),
        end_stop_waits=lambda: None,
    )


def _runner(body: Callable[..., object], input_type: object) -> Callable[[SimpleNamespace, bytes], Awaitable[object]]:  # SAFETY: the types of a task that the test stands in for
    task = SimpleNamespace(_body=body, _input_type=input_type, _ok_type=list[SlowRow], name='long_encode')
    # SAFETY: a `SimpleNamespace` with the members that `wrap_task_body` reads; the runner of an `async def` body gives a coroutine.
    return cast('Callable[[SimpleNamespace, bytes], Awaitable[object]]', wrap_task_body(cast('Any', task))[0])


def _kind_of(end: object) -> object:  # SAFETY: the runner gives a plain dict with the kind of the end
    return cast('dict[str, object]', end)['kind']


def _loop_of_no_child(monkeypatch: pytest.MonkeyPatch) -> None:
    """`later_loop_turn` as it answers on a loop that no child serves. The native one takes a native attempt only, and the attempt
    here is a stand-in."""

    async def on_a_loop() -> object:  # SAFETY: the test compares the answer with `None`
        return native.later_loop_turn(None)

    assert asyncio.run(on_a_loop()) is None, 'the stand-in below answers as the native function'

    def no_queue(_returned: object) -> None:  # SAFETY: it takes the stand-in attempt and reads nothing of it
        return None

    monkeypatch.setattr(pieces, '_core', SimpleNamespace(later_loop_turn=no_queue))


def test_a_long_encode_and_its_read_back_let_the_loop_turn_and_show_progress(monkeypatch: pytest.MonkeyPatch) -> None:
    _loop_of_no_child(monkeypatch)
    row = SlowRow('x')

    async def body(_attempt: object, _input: object) -> Ok[list[SlowRow]]:  # SAFETY: the body reads neither argument
        return Ok([row] * ROWS)

    steps: list[int] = []
    longest, end = asyncio.run(_longest_step_beside(_runner(body, type(None))(_attempt(steps), b'null')))
    assert _kind_of(end) == 'OK', end
    assert longest < LONGEST_STEP, f'the loop did not turn for {longest:.3f} s'
    assert len(steps) >= 3 * ROWS // 16 - 3, 'each pause of the encode, of the read back and of the encode of the read value counts one piece'


def test_the_decode_of_a_long_input_lets_the_loop_turn_and_counts_no_piece() -> None:
    async def body(_attempt: object, rows: list[SlowRow]) -> Ok[list[SlowRow]]:  # SAFETY: the body does not read the attempt
        return Ok(rows[:0])

    steps: list[int] = []
    stored = b'[' + b','.join([b'{"label":"x"}'] * ROWS) + b']'
    longest, end = asyncio.run(_longest_step_beside(_runner(body, list[SlowRow])(_attempt(steps), stored)))
    assert _kind_of(end) == 'OK', end
    assert longest < LONGEST_STEP, f'the loop did not turn for {longest:.3f} s'
    assert steps == []
