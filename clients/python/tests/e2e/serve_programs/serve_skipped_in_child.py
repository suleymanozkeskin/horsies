"""A user program that serves only in its first process: the process of a child skips `app.serve()` and ends."""

from __future__ import annotations

import asyncio
import sys

from tests.e2e.serve_programs import serve_async_script, serve_tasks
from tests import environment

if __name__ == '__main__':
    if serve_tasks.first_run_only(environment.required_variable('SERVE_PROGRAM_FIRST_RUN_MARKER')):
        raise SystemExit(asyncio.run(serve_async_script.main()))
    sys.stdout.write('a later process of the program skips serve\n')
    raise SystemExit(0)
