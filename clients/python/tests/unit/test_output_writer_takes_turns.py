"""The output writer of an attempt numbers its chunks 1, 2, 3 with no gap and no repeat, also when a body writes from
several places at once or leaves a write."""

from __future__ import annotations

import asyncio
import json
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from typing import Final, cast

import pytest

import horsies._core as _core
from horsies import HorsiesDefect
from horsies._context_calls import AsyncOutputWriter, OutputWriter

type _WireReply = tuple[bool, bytes, bytes]

WRITES: Final[int] = 6
BOUND_SECONDS: Final[float] = 5.0
_KEPT: Final[_WireReply] = (True, json.dumps({'answer': {}}).encode(), b'')
_REFUSED: Final[_WireReply] = (
    False,
    json.dumps(
        {
            'class': 'InvalidCall',
            'code': 'BYTE_SIZE_OUT_OF_RANGE',
            'retry': 'AFTER_CALL_CHANGE',
            'subject': {'call': 'WRITE_OUTPUT'},
            'field': 'chunk',
            'detail': 'the chunk has 0 bytes',
        }
    ).encode(),
    b'',
)


class _Core:
    """The members of a core attempt that a writer reads. It keeps the number of each chunk that the writer sends, and
    the most writes that ran at one time."""

    def __init__(self, reply: _WireReply = _KEPT) -> None:
        self.task_run_id = str(uuid.uuid4())
        self.retention_class_id = 1
        self.numbers: list[int] = []
        self.most_at_once = 0
        self.may_answer = asyncio.Event()
        self._reply = reply
        self._running = 0
        self._lock = threading.Lock()

    def _begin(self, meta: bytes) -> None:
        with self._lock:
            self.numbers.append(json.loads(meta)['args']['seq'])
            self._running += 1
            self.most_at_once = max(self.most_at_once, self._running)

    def _end(self) -> _WireReply:
        with self._lock:
            self._running -= 1
        return self._reply

    def run_wire_async(self, meta: bytes, values: bytes) -> asyncio.Future[_WireReply]:
        _ = values

        async def answered() -> _WireReply:
            await self.may_answer.wait()
            await asyncio.sleep(0)
            return self._end()

        self._begin(meta)
        return asyncio.ensure_future(answered())

    def run_wire_blocking(self, meta: bytes, values: bytes) -> _WireReply:
        _ = values
        self._begin(meta)
        threading.Event().wait(0.01)
        return self._end()


def _given(core: _Core) -> _core.CoreAttempt:
    return cast('_core.CoreAttempt', core)  # SAFETY: the fake has the members of a core attempt that a writer reads


@pytest.mark.asyncio
async def test_the_writes_that_tasks_of_a_body_start_at_once_run_one_at_a_time_with_the_next_number_each() -> None:
    core = _Core()
    core.may_answer.set()
    writer = AsyncOutputWriter(_given(core))
    await asyncio.wait_for(asyncio.gather(*(writer.write(b'part') for _ in range(WRITES))), timeout=BOUND_SECONDS)
    assert core.numbers == list(range(1, WRITES + 1))
    assert core.most_at_once == 1


def test_the_writes_that_threads_of_a_body_start_at_once_run_one_at_a_time_with_the_next_number_each() -> None:
    core = _Core()
    writer = OutputWriter(_given(core))
    with ThreadPoolExecutor(max_workers=WRITES) as pool:
        _ = list(pool.map(writer.write, [b'part'] * WRITES))
    assert core.numbers == list(range(1, WRITES + 1))
    assert core.most_at_once == 1


@pytest.mark.asyncio
async def test_a_write_after_a_cancelled_write_waits_for_it_and_takes_the_next_number() -> None:
    core = _Core()
    writer = AsyncOutputWriter(_given(core))
    left = asyncio.ensure_future(writer.write(b'left'))
    await asyncio.sleep(0.01)
    left.cancel()
    with pytest.raises(asyncio.CancelledError):
        await left
    after = asyncio.ensure_future(writer.write(b'after'))
    await asyncio.sleep(0.01)
    assert core.numbers == [1], 'the core has not answered the cancelled write yet'
    core.may_answer.set()
    await asyncio.wait_for(after, timeout=BOUND_SECONDS)
    assert core.numbers == [1, 2]


@pytest.mark.asyncio
async def test_a_refused_chunk_is_a_defect_and_the_next_chunk_takes_its_number() -> None:
    core = _Core(_REFUSED)
    core.may_answer.set()
    writer = AsyncOutputWriter(_given(core))
    for _ in range(2):
        with pytest.raises(HorsiesDefect, match='BYTE_SIZE_OUT_OF_RANGE'):
            await writer.write(b'')
    assert core.numbers == [1, 1]
