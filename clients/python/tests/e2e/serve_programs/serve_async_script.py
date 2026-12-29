"""A user program: `await app.serve()` of an `AsyncPerennial` app (run as a script file)."""

from __future__ import annotations

import asyncio
import sys

import perennial
from tests.e2e.serve_programs import serve_tasks


async def main() -> int:
    created = perennial.AsyncPerennial.create(
        serve_tasks.DEFINITIONS, database=serve_tasks.database(), worker=serve_tasks.build_worker()
    )
    assert isinstance(created, perennial.Ok), created
    async with created.value as app:
        stopped = await app.serve()
    sys.stdout.write(f'serve ended: {stopped!r}\n')
    return 0 if isinstance(stopped, perennial.Ok) else 1


if __name__ == '__main__':
    raise SystemExit(asyncio.run(main()))
