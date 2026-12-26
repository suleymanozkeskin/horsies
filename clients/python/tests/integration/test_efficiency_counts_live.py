"""Live TestRuntime exact count tests for the Python client efficiency catalog (#3062).

Each test exercises the real Rust PyO3 bridge against a temporary PostgreSQL database via
`TestRuntime` and asserts the target count for one catalog find.
"""

from __future__ import annotations

import asyncio
import builtins
import contextvars
from collections.abc import Callable
from datetime import timedelta
from types import ModuleType

import pytest

import horsies


@horsies.task(
    'eff_live_noop',
    execution=horsies.Execution.SHARED,
    timeout=timedelta(seconds=10),
    cancel_grace=timedelta(seconds=1),
    retry=horsies.Retry.none(),
    retention=horsies.Retention.days(1),
)
async def _noop_task(attempt: horsies.AsyncAttempt, value: int) -> horsies.TaskResult[int]:
    _ = attempt
    await asyncio.sleep(0)
    return horsies.Ok(value + 1)


_DEFS = horsies.Definitions(tasks=(_noop_task,))


async def _open(db_url: str) -> horsies.TestRuntime:
    res = await horsies.TestRuntime.create(_DEFS, url=db_url)
    assert isinstance(res, horsies.Ok), f'TestRuntime.create failed: {res}'
    return res.value


@pytest.mark.integration
@pytest.mark.asyncio
async def test_f_i02_adopt_alive_skips_all_tasks_when_zero_children_spawned(
    db_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with await _open(db_url) as rt:
        sent = await rt.app.send(_noop_task, 1)
        assert isinstance(sent, horsies.Sent)

        all_tasks_calls = 0
        orig_all_tasks = asyncio.all_tasks

        def spy_all_tasks(loop: asyncio.AbstractEventLoop | None = None) -> set[asyncio.Task[object]]:
            nonlocal all_tasks_calls
            all_tasks_calls += 1
            return orig_all_tasks(loop)

        monkeypatch.setattr(asyncio, 'all_tasks', spy_all_tasks)
        ran = await rt.run_until_idle(max_items=50)
        assert isinstance(ran, horsies.Ok)
        assert all_tasks_calls == 0, (
            f'F-I02: RunTasks::adopt_alive called asyncio.all_tasks {all_tasks_calls} time(s) for a body that spawned 0 child tasks'
        )


@pytest.mark.integration
@pytest.mark.asyncio
async def test_f_c01_run_wire_async_calls_get_running_loop_at_most_once(
    db_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with await _open(db_url) as rt:
        warm = await rt.app.ops.database_time()
        assert isinstance(warm, horsies.Found)

        calls = 0
        orig_get = asyncio.get_running_loop

        def spy_get() -> asyncio.AbstractEventLoop:
            nonlocal calls
            calls += 1
            return orig_get()

        monkeypatch.setattr(asyncio, 'get_running_loop', spy_get)
        out = await rt.app.ops.database_time()
        assert isinstance(out, horsies.Found)
        # completion_queue.rs already cached asyncio.get_running_loop in GET_RUNNING_LOOP (1st call);
        # any call seen by monkeypatch comes from the redundant capture_running() lookup (2nd call).
        assert calls == 0, (
            f'F-C01: run_wire_async made {calls} redundant asyncio.get_running_loop lookup(s) in capture_running() beyond GET_RUNNING_LOOP'
        )


@pytest.mark.integration
@pytest.mark.asyncio
async def test_f_c01_submit_avoids_call_done_callback_on_normal_completion(
    db_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with await _open(db_url) as rt:
        warm = await rt.app.ops.database_time()
        assert isinstance(warm, horsies.Found)

        loop = asyncio.get_running_loop()
        orig_create_future = loop.create_future
        done_callbacks = 0

        def spy_create_future() -> asyncio.Future[object]:
            fut: asyncio.Future[object] = orig_create_future()
            orig_add = fut.add_done_callback

            def spy_add(
                cb: Callable[[asyncio.Future[object]], object],
                *,
                context: contextvars.Context | None = None,
            ) -> None:
                nonlocal done_callbacks
                if type(cb).__name__ in ('CallDone', '_CallDone'):
                    done_callbacks += 1
                orig_add(cb, context=context)

            monkeypatch.setattr(fut, 'add_done_callback', spy_add)
            return fut

        monkeypatch.setattr(loop, 'create_future', spy_create_future)
        out = await rt.app.ops.database_time()
        assert isinstance(out, horsies.Found)
        assert done_callbacks == 0, (
            f'F-C01: completion_queue::submit attached {done_callbacks} CallDone callback(s) on a normal non-cancelled call'
        )


@pytest.mark.integration
@pytest.mark.asyncio
async def test_f_s02_coro_start_avoids_contextvars_import_per_body(
    db_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with await _open(db_url) as rt:
        # Warm up one-time PyOnceLock caches (COPY_CONTEXT and OCCUPANT_OF_CONTEXT).
        warm = await rt.app.send(_noop_task, -1)
        assert isinstance(warm, horsies.Sent)
        warm_ran = await rt.run_until_idle(max_items=50)
        assert isinstance(warm_ran, horsies.Ok)

        for i in range(3):
            sent = await rt.app.send(_noop_task, i)
            assert isinstance(sent, horsies.Sent)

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
        assert isinstance(ran, horsies.Ok)
        assert cv_imports == 0, (
            f'F-S02: PyCoroStart::create_task imported contextvars {cv_imports} time(s) across 3 task bodies'
        )
