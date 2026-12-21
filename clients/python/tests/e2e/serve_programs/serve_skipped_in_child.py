"""A user program that serves only in its first process: the process of a child skips `app.serve()` and ends."""

from __future__ import annotations

import asyncio
import sys

from tests import environment
from tests.e2e.serve_programs import serve_async_script, serve_tasks

if __name__ == '__main__':
    match serve_tasks.first_run_only(environment.required_variable('SERVE_PROGRAM_FIRST_RUN_MARKER')):
        case serve_tasks.FirstProcess():
            raise SystemExit(asyncio.run(serve_async_script.main()))
        case serve_tasks.LaterProcess():
            sys.stdout.write('a later process of the program skips serve\n')
            raise SystemExit(0)
