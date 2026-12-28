"""A user program whose worker name, pool size and log setting hold values of its own process. Each child runs the program
again, so each of them makes other values, and it serves the same definitions."""

from __future__ import annotations

import asyncio
import os
import socket
import sys
from datetime import timedelta

import perennial
from tests import environment
from tests.e2e.serve_programs import serve_tasks


def build_app() -> perennial.AsyncPerennial:
    process_id = os.getpid()
    drain = timedelta(seconds=5)
    created = perennial.AsyncPerennial.create(
        serve_tasks.DEFINITIONS,
        database=perennial.Database(
            url=environment.required_variable('DATABASE_URL'), pool_size=5 + process_id % 3, log_statements=process_id % 2 == 0
        ),
        worker=perennial.Worker(
            f'{socket.gethostname()}-{process_id}',
            isolated=perennial.IsolatedProcesses(count=1),
            shared_async=perennial.SharedAsyncProcesses(count=1, seats_per_process=2 + process_id % 3, max_drain_time=drain),
            shared_thread=perennial.SharedThreadProcesses(count=1, seats_per_process=2, max_drain_time=drain),
        ),
    )
    assert isinstance(created, perennial.Ok), created
    return created.value


async def main() -> int:
    async with build_app() as app:
        stopped = await app.serve()
    sys.stdout.write(f'serve ended: {stopped!r}\n')
    return 0 if isinstance(stopped, perennial.Ok) else 1


if __name__ == '__main__':
    raise SystemExit(asyncio.run(main()))
