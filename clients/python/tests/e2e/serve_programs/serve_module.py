"""A user program started as `python -m tests.e2e.serve_programs.serve_module`: async `app.serve()`."""

from __future__ import annotations

import asyncio

from tests.e2e.serve_programs import serve_async_script

if __name__ == '__main__':
    raise SystemExit(asyncio.run(serve_async_script.main()))
