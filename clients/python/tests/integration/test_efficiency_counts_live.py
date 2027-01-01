"""Exact count tests of the Python client on a live `TestRuntime`.

Each test runs the native bridge against a temporary PostgreSQL database and asserts the exact count of one path.
"""

from __future__ import annotations

import asyncio
import builtins
import contextvars
from collections.abc import Callable
from datetime import timedelta
from types import ModuleType

import pytest

import perennial


@perennial.task(
    'eff_live_noop',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(seconds=10),
    cancel_grace=timedelta(seconds=1),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(1),
)
async def _noop_task(attempt: perennial.AsyncAttempt, value: int) -> perennial.TaskResult[int]:
    _ = attempt
    await asyncio.sleep(0)
    return perennial.Ok(value + 1)


_DEFS = perennial.Definitions(tasks=(_noop_task,))


async def _open(db_url: str) -> perennial.TestRuntime:
    res = await perennial.TestRuntime.create(_DEFS, url=db_url)
    assert isinstance(res, perennial.Ok), f'TestRuntime.create failed: {res}'
    return res.value


@pytest.mark.integration
@pytest.mark.asyncio
async def test_coro_start_avoids_contextvars_import_per_body(
    db_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with await _open(db_url) as rt:
        # Warm up one-time PyOnceLock caches (COPY_CONTEXT and OCCUPANT_OF_CONTEXT).
        warm = await rt.app.send(_noop_task, -1)
        assert isinstance(warm, perennial.Sent)
        warm_ran = await rt.run_until_idle(max_items=50)
        assert isinstance(warm_ran, perennial.Ok)

        for i in range(3):
            sent = await rt.app.send(_noop_task, i)
            assert isinstance(sent, perennial.Sent)

        cv_imports = 0
        orig_import = builtins.__import__

        # SAFETY: wraps `builtins.__import__` with its stdlib signature to count imports of `'contextvars'`.
        def spy_import(
            name: str,
            globals: dict[str, object] | None = None,
            locals: dict[str, object] | None = None,
            fromlist: tuple[str, ...] = (),
            level: int = 0,
        ) -> ModuleType:
            nonlocal cv_imports
            if name == 'contextvars':
                cv_imports += 1
            return orig_import(name, globals, locals, fromlist, level)

        monkeypatch.setattr(builtins, '__import__', spy_import)
        ran = await rt.run_until_idle(max_items=50)
        assert isinstance(ran, perennial.Ok)
        assert cv_imports == 0, (
            f'PyCoroStart::create_task imported contextvars {cv_imports} time(s) across 3 task bodies'
        )
