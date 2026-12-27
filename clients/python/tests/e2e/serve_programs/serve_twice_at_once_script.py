"""A user program that calls `serve()` of a second app while the first one runs. It prints the defect of the second call as
`second serve: <text>` and goes on with the first worker. Each child of the worker runs this program too."""

from __future__ import annotations

import asyncio
import sys

import perennial
from tests.e2e.serve_programs import serve_tasks


def build_app() -> perennial.AsyncPerennial:
    created = perennial.AsyncPerennial.create(
        serve_tasks.DEFINITIONS, database=serve_tasks.database(), worker=serve_tasks.build_worker()
    )
    assert isinstance(created, perennial.Ok), created
    return created.value


async def main() -> int:
    async with build_app() as app, build_app() as second_app:
        serving = asyncio.create_task(app.serve())
        await asyncio.sleep(0)
        try:
            await second_app.serve()
        except perennial.PerennialDefect as defect:
            sys.stdout.write(f'second serve: {defect}\n')
            sys.stdout.flush()
        stopped = await serving
    return 0 if isinstance(stopped, perennial.Ok) else 1


if __name__ == '__main__':
    raise SystemExit(asyncio.run(main()))
