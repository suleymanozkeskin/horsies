"""A user program that serves one app until it is drained, and then another one with the same tasks. Each child of the
second worker runs this program from its start, so it reaches the `serve` of the first app."""

from __future__ import annotations

import asyncio
import sys

import horsies
from horsies.core.worker.child_entry import current_child_start
from tests.e2e.serve_programs import serve_tasks

_LIVE_WORKER_SECONDS = 60


def build_app(worker_name: str) -> horsies.AsyncHorsies:
    created = horsies.AsyncHorsies.create(
        serve_tasks.DEFINITIONS,
        database=serve_tasks.database(),
        worker=horsies.Worker(worker_name, isolated=horsies.IsolatedProcesses(count=1)),
    )
    assert isinstance(created, horsies.Ok), created
    return created.value


async def drain_the_live_worker(app: horsies.AsyncHorsies) -> None:
    async with asyncio.timeout(_LIVE_WORKER_SECONDS):
        while True:
            health = await app.ops.health()
            if isinstance(health, horsies.Found) and health.value.workers:
                drained = await app.ops.drain_worker(health.value.workers[0].id, reason='the program serves its second app')
                assert isinstance(drained, horsies.Applied), drained
                return
            await asyncio.sleep(0.2)


async def main() -> int:
    async with build_app('first-app') as first, build_app('second-app') as second:
        # A child of either worker ends in this `serve`; only the program itself drains the first worker.
        drain = asyncio.create_task(drain_the_live_worker(first)) if current_child_start() is None else None
        await first.serve()
        assert drain is not None
        await drain
        stopped = await second.serve()
    sys.stdout.write(f'second serve ended: {stopped!r}\n')
    return 0 if isinstance(stopped, horsies.Ok) else 1


if __name__ == '__main__':
    raise SystemExit(asyncio.run(main()))
