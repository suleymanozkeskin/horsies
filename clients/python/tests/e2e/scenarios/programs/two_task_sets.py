"""Scenario WRK-03: two workers of one queue with different tasks.

`app_both` registers `wrk03_rare` and `wrk03_common`. `app_common` registers `wrk03_common` only, as a worker of an
older build or of another service does. Both serve the queue `wrk03_queue`, so `app_common` can claim a run of
`wrk03_rare`, which it cannot run.
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from typing import Final, Never

import horsies
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import BODY_TIMEOUT, facts_of, mixed_worker, worker_app

QUEUE: Final = horsies.Queue('wrk03_queue', priority=5)
RARE: Final = 'wrk03_rare'
COMMON: Final = 'wrk03_common'
SEATS: Final = 2


@dataclass(frozen=True)
class Item:
    key: str


@dataclass(frozen=True)
class Program:
    definitions: horsies.Definitions
    rare: horsies.Task[Item, Item, Never]
    common: horsies.Task[Item, Item, Never]


@functools.cache
def program() -> Program:
    @horsies.task(RARE, execution=horsies.Execution.SHARED, timeout=BODY_TIMEOUT, queue=QUEUE)
    async def rare(attempt: horsies.AsyncAttempt, value: Item) -> horsies.TaskResult[Item]:
        await ledger.record_start_async(RARE, value.key, facts_of(attempt))
        return horsies.Ok(value)

    @horsies.task(COMMON, execution=horsies.Execution.SHARED, timeout=BODY_TIMEOUT, queue=QUEUE)
    async def common(attempt: horsies.AsyncAttempt, value: Item) -> horsies.TaskResult[Item]:
        await ledger.record_start_async(COMMON, value.key, facts_of(attempt))
        return horsies.Ok(value)

    return Program(definitions=horsies.Definitions(tasks=(rare, common)), rare=rare, common=common)


def __getattr__(name: str) -> horsies.AsyncHorsies:
    match name:
        case 'app_both':
            return worker_app(program().definitions, mixed_worker('wrk03-both', isolated=1, shared_seats=SEATS))
        case 'app_common':
            only_common = horsies.Definitions(tasks=(program().common,))
            return worker_app(only_common, mixed_worker('wrk03-common', isolated=1, shared_seats=SEATS))
        case _:
            raise AttributeError(name)
