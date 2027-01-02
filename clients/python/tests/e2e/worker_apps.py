"""Worker app entry points loaded via `PERENNIAL_APP_LOCATOR` by live worker subprocesses in E2E tests."""

from __future__ import annotations

import asyncio
import contextvars
import os
import pathlib
import time
from dataclasses import dataclass
from typing import cast
from datetime import timedelta

import perennial
from tests import environment
from tests.spec_programs_support import install_all_fake_clients

_CTX_TAG: contextvars.ContextVar[str] = contextvars.ContextVar('perennial_e2e_ctx_tag', default='unset')

Q_ASYNC = perennial.Queue('e2e_async', priority=1)
Q_THREAD = perennial.Queue('e2e_thread', priority=1)
Q_ISO = perennial.Queue('e2e_iso', priority=1)
Q_WF = perennial.Queue('e2e_wf', priority=2)
PROGRESS = perennial.PublishedValue('e2e_progress', int)


@perennial.task(
    'ctx_isolation_task',
    execution=perennial.Execution.SHARED,
    queue=Q_ASYNC,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=15),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(7),
)
async def ctx_isolation_task(attempt: perennial.AsyncAttempt, tag: str) -> perennial.TaskResult[str]:
    before = _CTX_TAG.get()
    _CTX_TAG.set(tag)
    await asyncio.sleep(0.08)
    after = _CTX_TAG.get()
    return perennial.Ok(f'pid={os.getpid()}:before={before}:after={after}:att={attempt.number}')


@dataclass(frozen=True)
class ThreadGilResult:
    label: str
    pid: int
    start: float
    end: float
    fencing_token: int


@perennial.task(
    'thread_gil_task',
    execution=perennial.Execution.SHARED,
    queue=Q_THREAD,
    timeout=timedelta(seconds=15),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(7),
    published=(PROGRESS,),
)
def thread_gil_task(attempt: perennial.Attempt, label: str) -> perennial.TaskResult[ThreadGilResult]:
    start = time.monotonic()
    attempt.publish(PROGRESS, 50)
    time.sleep(0.25)
    attempt.publish(PROGRESS, 100)
    end = time.monotonic()
    return perennial.Ok(
        ThreadGilResult(label=label, pid=os.getpid(), start=start, end=end, fencing_token=attempt.fencing_token)
    )


@perennial.task(
    'isolated_sleep_task',
    execution=perennial.Execution.ISOLATED,
    queue=Q_ISO,
    cancel_grace=timedelta(seconds=1),
    on_stop_request=perennial.OnStopRequest.KILL_AFTER_GRACE,
    timeout=timedelta(seconds=30),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(7),
)
async def isolated_sleep_task(attempt: perennial.AsyncAttempt, marker_path: str) -> perennial.TaskResult[str]:
    if marker_path:
        pathlib.Path(marker_path).write_text(f'{os.getpid()}\n', encoding='utf-8')
    for _ in range(200):
        if isinstance(attempt.stop_request(), perennial.StopRequested):
            await asyncio.sleep(0.05)
            break
        await asyncio.sleep(0.05)
    return perennial.Ok(f'finished:{os.getpid()}')


_REPAIR_FIXED: bool = environment.repair_fixed()


@perennial.durable_function(
    'repair_live_flow',
    version=1,
    execution=perennial.Execution.SHARED,
    queue=Q_WF,
    deadline=perennial.RunDeadline.after(timedelta(minutes=10)),
    retention=perennial.Retention.days(7),
)
async def repair_live_flow(ctx: perennial.AsyncWorkflowContext, x: int) -> perennial.WorkflowResult[int]:
    if not _REPAIR_FIXED:
        raise RuntimeError('simulated live workflow bug before fix')
    await ctx.sleep(timedelta(milliseconds=150))
    return perennial.Ok(x * 3)


def _append_text(path: str, text: str) -> None:
    with pathlib.Path(path).open('a', encoding='utf-8') as fh:
        fh.write(text)


def _child_start_hook() -> None:
    marker = environment.hook_marker_file()
    if marker is not None:
        p = pathlib.Path(marker)
        with p.open('a', encoding='utf-8') as fh:
            fh.write(f'pid={os.getpid()}\n')


RUNTIME_MODES_DEFS = perennial.Definitions(
    tasks=(ctx_isolation_task, thread_gil_task, isolated_sleep_task),
)

REPAIR_DEFS = perennial.Definitions(
    workflows=(repair_live_flow,),
)


def _unwrap_app(res: perennial.Ok[perennial.AsyncPerennial] | perennial.Err[perennial.InvalidConfig]) -> perennial.AsyncPerennial:
    assert isinstance(res, perennial.Ok), f'AsyncPerennial.create failed: {res}'
    return res.value


def _db() -> perennial.Database:
    return perennial.Database(url=environment.app_database_url())


def _build_runtime_modes_app(*, with_hook: bool = False) -> perennial.AsyncPerennial:
    hook = (
        perennial.ChildProcessStart(_child_start_hook, max_duration=timedelta(seconds=5))
        if with_hook
        else None
    )
    worker = perennial.Worker(
        'e2e-modes',
        shared_async=perennial.SharedAsyncProcesses(
            count=1,
            seats_per_process=4,
            max_drain_time=timedelta(seconds=5),
        ),
        shared_thread=perennial.SharedThreadProcesses(
            count=1,
            seats_per_process=2,
            max_drain_time=timedelta(seconds=5),
        ),
        isolated=perennial.IsolatedProcesses(count=1),
        child_process_start=hook,
        workflows=perennial.WorkflowPolicy(wake_up_crash_limit=2),
        shutdown_wait_limit=timedelta(seconds=10),
    )
    return _unwrap_app(perennial.AsyncPerennial.create(RUNTIME_MODES_DEFS, database=_db(), worker=worker))


def _build_repair_app() -> perennial.AsyncPerennial:
    worker = perennial.Worker(
        'e2e-repair',
        shared_async=perennial.SharedAsyncProcesses(
            count=1,
            seats_per_process=4,
            max_drain_time=timedelta(seconds=5),
        ),
        workflows=perennial.WorkflowPolicy(wake_up_crash_limit=2),
        shutdown_wait_limit=timedelta(seconds=10),
    )
    return _unwrap_app(perennial.AsyncPerennial.create(REPAIR_DEFS, database=_db(), worker=worker))


def _build_spec_program_app(name: str) -> perennial.AsyncPerennial:
    db_url = environment.app_database_url()
    install_all_fake_clients(database_url=db_url)
    match name:
        case 'quick_start_app':
            from quick_start.app import DEFINITIONS  # type: ignore[import-not-found]  # SAFETY: on sys.path since install_all_fake_clients; the frozen program has no stubs

            return _unwrap_app(
                perennial.AsyncPerennial.create(
                    DEFINITIONS,
                    database=_db(),
                    worker=perennial.Worker(
                        'qs-live',
                        shared_async=perennial.SharedAsyncProcesses(
                            count=1, seats_per_process=4, max_drain_time=timedelta(seconds=5)
                        ),
                        shutdown_wait_limit=timedelta(seconds=10),
                    ),
                )
            )
        case 'keyed_send_app':
            from keyed_send.app import DEFINITIONS  # type: ignore[import-not-found]  # SAFETY: on sys.path since install_all_fake_clients; the frozen program has no stubs

            return _unwrap_app(
                perennial.AsyncPerennial.create(
                    DEFINITIONS,
                    database=_db(),
                    worker=perennial.Worker(
                        'ks-live',
                        shared_async=perennial.SharedAsyncProcesses(
                            count=1, seats_per_process=4, max_drain_time=timedelta(seconds=5)
                        ),
                        shutdown_wait_limit=timedelta(seconds=10),
                    ),
                )
            )
        case 'durable_order_app':
            from durable_order.app import DEFINITIONS  # type: ignore[import-not-found]  # SAFETY: on sys.path since install_all_fake_clients; the frozen program has no stubs

            return _unwrap_app(
                perennial.AsyncPerennial.create(
                    DEFINITIONS,
                    database=_db(),
                    worker=perennial.Worker(
                        'do-live',
                        shared_async=perennial.SharedAsyncProcesses(
                            count=1, seats_per_process=4, max_drain_time=timedelta(seconds=5)
                        ),
                        workflows=perennial.WorkflowPolicy(wake_up_crash_limit=3),
                        shutdown_wait_limit=timedelta(seconds=10),
                    ),
                )
            )
        case 'graph_fanout_app':
            from graph_fanout.app import DEFINITIONS  # type: ignore[import-not-found]  # SAFETY: on sys.path since install_all_fake_clients; the frozen program has no stubs

            return _unwrap_app(
                perennial.AsyncPerennial.create(
                    DEFINITIONS,
                    database=_db(),
                    worker=perennial.Worker(
                        'gf-live',
                        shared_async=perennial.SharedAsyncProcesses(
                            count=1, seats_per_process=4, max_drain_time=timedelta(seconds=5)
                        ),
                        workflows=perennial.WorkflowPolicy(wake_up_crash_limit=3),
                        shutdown_wait_limit=timedelta(seconds=10),
                    ),
                )
            )
        case 'acme_billing_app':
            from billing.app import DEFINITIONS  # type: ignore[import-not-found]  # SAFETY: on sys.path since install_all_fake_clients; the frozen program has no stubs

            return _unwrap_app(
                perennial.AsyncPerennial.create(
                    DEFINITIONS,
                    database=_db(),
                    worker=perennial.Worker(
                        'ab-live',
                        shared_async=perennial.SharedAsyncProcesses(
                            count=1, seats_per_process=8, max_drain_time=timedelta(seconds=5)
                        ),
                        workflows=perennial.WorkflowPolicy(wake_up_crash_limit=3),
                        shutdown_wait_limit=timedelta(seconds=10),
                    ),
                )
            )
        case _:
            raise AttributeError(name)


class E2eRetryableErr(perennial.Error, code='E2E_RETRYABLE'):
    attempt: int


@perennial.task(
    'fencing_retry_task',
    execution=perennial.Execution.SHARED,
    queue=Q_ASYNC,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=10),
    retry=perennial.Retry.fixed(
        max_attempts=3,
        delay=timedelta(seconds=1),
        on=(E2eRetryableErr,),
    ),
    retention=perennial.Retention.days(7),
)
async def fencing_retry_task(attempt: perennial.AsyncAttempt, log_path: str) -> perennial.TaskResult[dict[str, int], E2eRetryableErr]:
    tok_a = attempt.fencing_token
    tok_b = attempt.fencing_token
    assert tok_a == tok_b and tok_a is not None
    if log_path:
        _append_text(log_path, f'{attempt.number}:{tok_a}\n')
    if attempt.number == 1:
        return perennial.Err(E2eRetryableErr(attempt=1))
    return perennial.Ok({'attempt': attempt.number, 'token': tok_a})


@perennial.task(
    'timeout_e2e_task',
    execution=perennial.Execution.ISOLATED,
    queue=Q_ISO,
    cancel_grace=timedelta(milliseconds=250),
    on_stop_request=perennial.OnStopRequest.KILL_AFTER_GRACE,
    timeout=timedelta(seconds=1),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(7),
)
async def timeout_e2e_task(attempt: perennial.AsyncAttempt, seconds: float) -> perennial.TaskResult[str]:
    _ = attempt
    await asyncio.sleep(seconds)
    return perennial.Ok('finished')


@perennial.task(
    'e2e_db_target_task',
    execution=perennial.Execution.SHARED,
    queue=Q_ASYNC,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=10),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(7),
)
async def e2e_db_target_task(attempt: perennial.AsyncAttempt, val: int) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(val * 10)


@perennial.database_step_task(
    'e2e_db_step_task',
    timeout=timedelta(seconds=10),
    retry=perennial.Retry.none(),
)
async def e2e_db_step_task(tx: perennial.AsyncCallerTransaction, x: int) -> perennial.DatabaseStepResult[dict[str, object]]:
    rows_list = (await tx.connection.execute('SELECT $1::int + 7', (x,))).rows
    assert len(rows_list) == 1
    # SAFETY: the one row of `SELECT $1::int + 7` holds one int column
    computed = int(cast('int', rows_list[0][0]))
    sent = await tx.now.send(e2e_db_target_task, computed)
    assert isinstance(sent, perennial.SentOnCommit), sent
    sent_text = sent.run.id.to_text()
    result: dict[str, object] = {'computed': computed, 'sent_task_id': sent_text}  # SAFETY: the result maps computed and sent id keys to an int and a str
    return perennial.Ok(result)


@perennial.durable_function(
    'e2e_db_step_flow',
    version=1,
    execution=perennial.Execution.SHARED,
    queue=Q_WF,
    deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
    retention=perennial.Retention.days(7),
)
async def e2e_db_step_flow(ctx: perennial.AsyncWorkflowContext, x: int) -> perennial.WorkflowResult[dict[str, object]]:
    res = await ctx.run_database_step(e2e_db_step_task, x)
    assert isinstance(res, perennial.Completed), res
    return perennial.Ok(res.value)


EXTRA_RUNTIME_DEFS = perennial.Definitions(
    tasks=(ctx_isolation_task, fencing_retry_task, timeout_e2e_task, e2e_db_target_task, e2e_db_step_task),
    workflows=(e2e_db_step_flow,),
)


def _build_extra_runtime_app(*, with_notice_file: bool = False) -> perennial.AsyncPerennial:
    worker = perennial.Worker(
        'e2e-extra',
        shared_async=perennial.SharedAsyncProcesses(
            count=1,
            seats_per_process=4,
            max_drain_time=timedelta(seconds=5),
        ),
        isolated=perennial.IsolatedProcesses(count=1),
        workflows=perennial.WorkflowPolicy(wake_up_crash_limit=2),
        shutdown_wait_limit=timedelta(seconds=10),
    )
    app = _unwrap_app(perennial.AsyncPerennial.create(EXTRA_RUNTIME_DEFS, database=_db(), worker=worker))
    if with_notice_file:
        notice_path = environment.notice_marker_file()

        def _on_notice(ev: perennial.FeedEvent) -> None:
            if notice_path is not None:
                with pathlib.Path(notice_path).open('a', encoding='utf-8') as fh:
                    fh.write(f'{type(ev).__name__}\n')

        app.ops.on_notice(_on_notice)
    return app


def __getattr__(name: str) -> perennial.AsyncPerennial:
    match name:
        case 'runtime_modes_app':
            return _build_runtime_modes_app(with_hook=False)
        case 'hook_app':
            return _build_runtime_modes_app(with_hook=True)
        case 'repair_app':
            return _build_repair_app()
        case 'extra_runtime_app':
            return _build_extra_runtime_app(with_notice_file=False)
        case 'notice_app':
            return _build_extra_runtime_app(with_notice_file=True)
        case 'quick_start_app' | 'keyed_send_app' | 'durable_order_app' | 'graph_fanout_app' | 'acme_billing_app':
            return _build_spec_program_app(name)
        case _:
            raise AttributeError(name)
