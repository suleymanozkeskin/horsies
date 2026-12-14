"""Worker app entry points loaded via `HORSIES_APP_LOCATOR` by live worker subprocesses in E2E tests."""

from __future__ import annotations

import asyncio
import contextvars
import os
import pathlib
import time
from datetime import timedelta
from typing import Any

import horsies
from tests.v9_programs_support import install_all_fake_clients

_CTX_TAG: contextvars.ContextVar[str] = contextvars.ContextVar('horsies_e2e_ctx_tag', default='unset')

Q_ASYNC = horsies.Queue('e2e_async', priority=1)
Q_THREAD = horsies.Queue('e2e_thread', priority=1)
Q_ISO = horsies.Queue('e2e_iso', priority=1)
Q_WF = horsies.Queue('e2e_wf', priority=2)
PROGRESS = horsies.PublishedValue('e2e_progress', int)


@horsies.task(
    'ctx_isolation_task',
    execution=horsies.Execution.shared_async(Q_ASYNC, cancel_grace=timedelta(seconds=1)),
    timeout=timedelta(seconds=15),
    retry=horsies.Retry.none(),
    retention=horsies.Retention.days(7),
)
async def ctx_isolation_task(attempt: horsies.AsyncAttempt, tag: str) -> horsies.TaskResult[str]:
    before = _CTX_TAG.get()
    _CTX_TAG.set(tag)
    await asyncio.sleep(0.08)
    after = _CTX_TAG.get()
    return horsies.Ok(f'pid={os.getpid()}:before={before}:after={after}:att={attempt.number}')


@horsies.task(
    'thread_gil_task',
    execution=horsies.Execution.shared_thread(Q_THREAD),
    timeout=timedelta(seconds=15),
    retry=horsies.Retry.none(),
    retention=horsies.Retention.days(7),
    published=(PROGRESS,),
)
def thread_gil_task(attempt: horsies.Attempt, label: str) -> horsies.TaskResult[dict[str, object]]:
    start = time.monotonic()
    _ = attempt.publish(PROGRESS, 50)
    time.sleep(0.25)
    _ = attempt.publish(PROGRESS, 100)
    end = time.monotonic()
    return horsies.Ok(
        {
            'label': label,
            'pid': os.getpid(),
            'start': start,
            'end': end,
            'fencing_token': attempt.fencing_token,
        }
    )


@horsies.task(
    'isolated_sleep_task',
    execution=horsies.Execution.isolated(
        Q_ISO,
        cancel_grace=timedelta(seconds=1),
        on_stop_request=horsies.OnStopRequest.KILL_AFTER_GRACE,
    ),
    timeout=timedelta(seconds=30),
    retry=horsies.Retry.none(),
    retention=horsies.Retention.days(7),
)
async def isolated_sleep_task(attempt: horsies.AsyncAttempt, marker_path: str) -> horsies.TaskResult[str]:
    if marker_path:
        pathlib.Path(marker_path).write_text(f'{os.getpid()}\n', encoding='utf-8')
    for _ in range(200):
        if attempt.stop_request() is not None:
            await asyncio.sleep(0.05)
            break
        await asyncio.sleep(0.05)
    return horsies.Ok(f'finished:{os.getpid()}')


_REPAIR_FIXED: bool = os.environ.get('HORSIES_REPAIR_FIXED') == '1'


@horsies.durable_function(
    'repair_live_flow',
    version=1,
    execution=horsies.WorkflowExecution.shared_async(Q_WF),
    deadline=timedelta(minutes=10),
    retention=horsies.Retention.days(7),
)
async def repair_live_flow(ctx: horsies.AsyncWorkflowContext, x: int) -> horsies.WorkflowResult[int]:
    if not _REPAIR_FIXED:
        raise RuntimeError('simulated live workflow bug before fix')
    await ctx.sleep(timedelta(milliseconds=150))
    return horsies.Ok(x * 3)


def _child_start_hook() -> None:
    marker = os.environ.get('HORSIES_HOOK_MARKER_FILE', '')
    if marker:
        p = pathlib.Path(marker)
        with p.open('a', encoding='utf-8') as fh:
            fh.write(f'pid={os.getpid()}\n')


RUNTIME_MODES_DEFS = horsies.Definitions(
    tasks=(ctx_isolation_task, thread_gil_task, isolated_sleep_task),
)

REPAIR_DEFS = horsies.Definitions(
    workflows=(repair_live_flow,),
)


def _unwrap_app(res: Any) -> horsies.AsyncHorsies:
    assert isinstance(res, horsies.Ok), f'AsyncHorsies.create failed: {res}'
    return res.value


def _db() -> horsies.Database:
    return horsies.Database(url=os.environ['DATABASE_URL'])


def _build_runtime_modes_app(*, with_hook: bool = False) -> horsies.AsyncHorsies:
    hook = (
        horsies.ChildProcessStart(_child_start_hook, max_duration=timedelta(seconds=5))
        if with_hook
        else None
    )
    worker = horsies.Worker(
        'e2e-modes',
        shared_async=horsies.SharedAsyncProcesses(
            count=1,
            seats_per_process=4,
            max_drain_time=timedelta(seconds=5),
        ),
        shared_thread=horsies.SharedThreadProcesses(
            count=1,
            seats_per_process=2,
            max_drain_time=timedelta(seconds=5),
        ),
        isolated=horsies.IsolatedProcesses(count=1),
        child_process_start=hook,
        workflows=horsies.WorkflowPolicy(wake_up_crash_limit=2),
        shutdown_wait_limit=timedelta(seconds=10),
    )
    return _unwrap_app(horsies.AsyncHorsies.create(RUNTIME_MODES_DEFS, database=_db(), worker=worker))


def _build_repair_app() -> horsies.AsyncHorsies:
    worker = horsies.Worker(
        'e2e-repair',
        shared_async=horsies.SharedAsyncProcesses(
            count=1,
            seats_per_process=4,
            max_drain_time=timedelta(seconds=5),
        ),
        workflows=horsies.WorkflowPolicy(wake_up_crash_limit=2),
        shutdown_wait_limit=timedelta(seconds=10),
    )
    return _unwrap_app(horsies.AsyncHorsies.create(REPAIR_DEFS, database=_db(), worker=worker))


def _build_v9_program_app(name: str) -> horsies.AsyncHorsies:
    db_url = os.environ['DATABASE_URL']
    install_all_fake_clients(database_url=db_url)
    if name == 'quick_start_app':
        from quick_start.app import DEFINITIONS  # type: ignore[import-not-found]

        return _unwrap_app(
            horsies.AsyncHorsies.create(
                DEFINITIONS,
                database=_db(),
                worker=horsies.Worker(
                    'qs-live',
                    shared_async=horsies.SharedAsyncProcesses(
                        count=1, seats_per_process=4, max_drain_time=timedelta(seconds=5)
                    ),
                    shutdown_wait_limit=timedelta(seconds=10),
                ),
            )
        )
    if name == 'keyed_send_app':
        from keyed_send.app import DEFINITIONS  # type: ignore[import-not-found]

        return _unwrap_app(
            horsies.AsyncHorsies.create(
                DEFINITIONS,
                database=_db(),
                worker=horsies.Worker(
                    'ks-live',
                    shared_async=horsies.SharedAsyncProcesses(
                        count=1, seats_per_process=4, max_drain_time=timedelta(seconds=5)
                    ),
                    shutdown_wait_limit=timedelta(seconds=10),
                ),
            )
        )
    if name == 'durable_order_app':
        from durable_order.app import DEFINITIONS  # type: ignore[import-not-found]

        return _unwrap_app(
            horsies.AsyncHorsies.create(
                DEFINITIONS,
                database=_db(),
                worker=horsies.Worker(
                    'do-live',
                    shared_async=horsies.SharedAsyncProcesses(
                        count=1, seats_per_process=4, max_drain_time=timedelta(seconds=5)
                    ),
                    workflows=horsies.WorkflowPolicy(wake_up_crash_limit=3),
                    shutdown_wait_limit=timedelta(seconds=10),
                ),
            )
        )
    if name == 'graph_fanout_app':
        from graph_fanout.app import DEFINITIONS  # type: ignore[import-not-found]

        return _unwrap_app(
            horsies.AsyncHorsies.create(
                DEFINITIONS,
                database=_db(),
                worker=horsies.Worker(
                    'gf-live',
                    shared_async=horsies.SharedAsyncProcesses(
                        count=1, seats_per_process=4, max_drain_time=timedelta(seconds=5)
                    ),
                    workflows=horsies.WorkflowPolicy(wake_up_crash_limit=3),
                    shutdown_wait_limit=timedelta(seconds=10),
                ),
            )
        )
    if name == 'acme_billing_app':
        from billing.app import DEFINITIONS  # type: ignore[import-not-found]

        return _unwrap_app(
            horsies.AsyncHorsies.create(
                DEFINITIONS,
                database=_db(),
                worker=horsies.Worker(
                    'ab-live',
                    shared_async=horsies.SharedAsyncProcesses(
                        count=1, seats_per_process=8, max_drain_time=timedelta(seconds=5)
                    ),
                    workflows=horsies.WorkflowPolicy(wake_up_crash_limit=3),
                    shutdown_wait_limit=timedelta(seconds=10),
                ),
            )
        )
    raise AttributeError(name)


def __getattr__(name: str) -> Any:
    if name == 'runtime_modes_app':
        return _build_runtime_modes_app(with_hook=False)
    if name == 'hook_app':
        return _build_runtime_modes_app(with_hook=True)
    if name == 'repair_app':
        return _build_repair_app()
    if name in (
        'quick_start_app',
        'keyed_send_app',
        'durable_order_app',
        'graph_fanout_app',
        'acme_billing_app',
    ):
        return _build_v9_program_app(name)
    raise AttributeError(name)
