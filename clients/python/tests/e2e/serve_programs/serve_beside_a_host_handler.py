"""A user program with a stop handler of its own on the event loop: it serves, and then it gets a second SIGTERM."""

from __future__ import annotations

import asyncio
import os
import signal
import sys

import perennial
from tests.e2e.serve_programs import serve_tasks


async def main() -> int:
    stops: list[str] = []
    asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, stops.append, 'stop')
    created = perennial.AsyncPerennial.create(
        serve_tasks.DEFINITIONS, database=serve_tasks.database(), worker=serve_tasks.build_worker()
    )
    assert isinstance(created, perennial.Ok), created
    async with created.value as app:
        stopped = await app.serve()
    during = len(stops)
    os.kill(os.getpid(), signal.SIGTERM)
    await asyncio.sleep(0.2)
    sys.stdout.write(f'served: {isinstance(stopped, perennial.Ok)}, stops of the host during: {during}, after: {len(stops) - during}\n')
    return 0


if __name__ == '__main__':
    raise SystemExit(asyncio.run(main()))
