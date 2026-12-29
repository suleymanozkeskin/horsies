"""A user program that runs `app.serve()` in a task and cancels the task when the file of its first argument names the
process. The children of the worker run this program too: the file names the worker, so they go on."""

from __future__ import annotations

import asyncio
import os
import pathlib
import sys

import perennial
from tests.e2e.serve_programs import serve_tasks


def _names_this_process(stop_file: pathlib.Path) -> bool:
    return stop_file.exists() and stop_file.read_text(encoding='utf-8') == str(os.getpid())


async def main(stop_file: pathlib.Path) -> int:
    created = perennial.AsyncPerennial.create(
        serve_tasks.DEFINITIONS, database=serve_tasks.database(), worker=serve_tasks.build_worker()
    )
    assert isinstance(created, perennial.Ok), created
    async with created.value as app:
        serving = asyncio.create_task(app.serve())
        while not _names_this_process(stop_file):
            await asyncio.sleep(0.05)
        serving.cancel()
        try:
            await serving
        except asyncio.CancelledError:
            sys.stdout.write('serve was cancelled\n')
    return 0


if __name__ == '__main__':
    raise SystemExit(asyncio.run(main(pathlib.Path(sys.argv[1]))))
