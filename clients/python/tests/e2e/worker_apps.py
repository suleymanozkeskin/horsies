"""Worker app entry points loaded via `HORSIES_APP_LOCATOR` by live worker subprocesses in E2E tests."""

from __future__ import annotations

import asyncio
import contextvars
import os
import pathlib
import time
from dataclasses import dataclass
from typing import cast
from datetime import timedelta

import horsies
from tests import environment
from tests.spec_programs_support import install_all_fake_clients

_CTX_TAG: contextvars.ContextVar[str] = contextvars.ContextVar('horsies_e2e_ctx_tag', default='unset')

Q_ASYNC = horsies.Queue('e2e_async', priority=1)
Q_THREAD = horsies.Queue('e2e_thread', priority=1)
Q_ISO = horsies.Queue('e2e_iso', priority=1)
Q_WF = horsies.Queue('e2e_wf', priority=2)
PROGRESS = horsies.PublishedValue('e2e_progress', int)


@horsies.task(
    'ctx_isolation_task',
    execution=horsies.Execution.SHARED,
    queue=Q_ASYNC,
    cancel_grace=timedelta(seconds=1),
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


@dataclass(frozen=True)
class ThreadGilResult:
    label: str
    pid: int
    start: float
    end: float
    fencing_token: int


@horsies.task(
    'thread_gil_task',
    execution=horsies.Execution.SHARED,
    queue=Q_THREAD,
    timeout=timedelta(seconds=15),
    retry=horsies.Retry.none(),
    retention=horsies.Retention.days(7),
    published=(PROGRESS,),
)
def thread_gil_task(attempt: horsies.Attempt, label: str) -> horsies.TaskResult[ThreadGilResult]:
    start = time.monotonic()
    attempt.publish(PROGRESS, 50)
    time.sleep(0.25)
    attempt.publish(PROGRESS, 100)
    end = time.monotonic()
    return horsies.Ok(
        ThreadGilResult(label=label, pid=os.getpid(), start=start, end=end, fencing_token=attempt.fencing_token)
    )


@horsies.task(
    'isolated_sleep_task',
    execution=horsies.Execution.ISOLATED,
    queue=Q_ISO,
    cancel_grace=timedelta(seconds=1),
    on_stop_request=horsies.OnStopRequest.KILL_AFTER_GRACE,
    timeout=timedelta(seconds=30),
    retry=horsies.Retry.none(),
    retention=horsies.Retention.days(7),
)
async def isolated_sleep_task(attempt: horsies.AsyncAttempt, marker_path: str) -> horsies.TaskResult[str]:
    if marker_path:
        pathlib.Path(marker_path).write_text(f'{os.getpid()}\n', encoding='utf-8')
    for _ in range(200):
        if isinstance(attempt.stop_request(), horsies.StopRequested):
            await asyncio.sleep(0.05)
            break
        await asyncio.sleep(0.05)
    return horsies.Ok(f'finished:{os.getpid()}')


_REPAIR_FIXED: bool = environment.repair_fixed()


@horsies.durable_function(
    'repair_live_flow',
    version=1,
    execution=horsies.Execution.SHARED,
    queue=Q_WF,
    deadline=timedelta(minutes=10),
    retention=horsies.Retention.days(7),
)
async def repair_live_flow(ctx: horsies.AsyncWorkflowContext, x: int) -> horsies.WorkflowResult[int]:
    if not _REPAIR_FIXED:
        raise RuntimeError('simulated live workflow bug before fix')
    await ctx.sleep(timedelta(milliseconds=150))
    return horsies.Ok(x * 3)


def _append_text(path: str, text: str) -> None:
    with pathlib.Path(path).open('a', encoding='utf-8') as fh:
        fh.write(text)


def _child_start_hook() -> None:
    marker = environment.hook_marker_file()
    if marker is not None:
        p = pathlib.Path(marker)
        with p.open('a', encoding='utf-8') as fh:
            fh.write(f'pid={os.getpid()}\n')


RUNTIME_MODES_DEFS = horsies.Definitions(
    tasks=(ctx_isolation_task, thread_gil_task, isolated_sleep_task),
)

REPAIR_DEFS = horsies.Definitions(
    workflows=(repair_live_flow,),
)


def _unwrap_app(res: horsies.Ok[horsies.AsyncHorsies] | horsies.Err[horsies.InvalidConfig]) -> horsies.AsyncHorsies:
    assert isinstance(res, horsies.Ok), f'AsyncHorsies.create failed: {res}'
    return res.value


def _db() -> horsies.Database:
    return horsies.Database(url=environment.app_database_url())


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


def _build_spec_program_app(name: str) -> horsies.AsyncHorsies:
    db_url = environment.app_database_url()
    install_all_fake_clients(database_url=db_url)
    match name:
        case 'quick_start_app':
            from quick_start.app import DEFINITIONS  # type: ignore[import-not-found]  # SAFETY: on sys.path since install_all_fake_clients; the frozen program has no stubs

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
        case 'keyed_send_app':
            from keyed_send.app import DEFINITIONS  # type: ignore[import-not-found]  # SAFETY: on sys.path since install_all_fake_clients; the frozen program has no stubs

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
        case 'durable_order_app':
            from durable_order.app import DEFINITIONS  # type: ignore[import-not-found]  # SAFETY: on sys.path since install_all_fake_clients; the frozen program has no stubs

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
        case 'graph_fanout_app':
            from graph_fanout.app import DEFINITIONS  # type: ignore[import-not-found]  # SAFETY: on sys.path since install_all_fake_clients; the frozen program has no stubs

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
        case 'acme_billing_app':
            from billing.app import DEFINITIONS  # type: ignore[import-not-found]  # SAFETY: on sys.path since install_all_fake_clients; the frozen program has no stubs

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
        case _:
            raise AttributeError(name)


class E2eRetryableErr(horsies.Error, code='E2E_RETRYABLE'):
    attempt: int


@horsies.task(
    'fencing_retry_task',
    execution=horsies.Execution.SHARED,
    queue=Q_ASYNC,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=10),
    retry=horsies.Retry.fixed(
        max_attempts=3,
        delay=timedelta(seconds=1),
        on=(E2eRetryableErr,),
    ),
    retention=horsies.Retention.days(7),
)
async def fencing_retry_task(attempt: horsies.AsyncAttempt, log_path: str) -> horsies.TaskResult[dict[str, int], E2eRetryableErr]:
    tok_a = attempt.fencing_token
    tok_b = attempt.fencing_token
    assert tok_a == tok_b and tok_a is not None
    if log_path:
        _append_text(log_path, f'{attempt.number}:{tok_a}\n')
    if attempt.number == 1:
        return horsies.Err(E2eRetryableErr(attempt=1))
    return horsies.Ok({'attempt': attempt.number, 'token': tok_a})


@horsies.task(
    'timeout_e2e_task',
    execution=horsies.Execution.ISOLATED,
    queue=Q_ISO,
    cancel_grace=timedelta(milliseconds=250),
    on_stop_request=horsies.OnStopRequest.KILL_AFTER_GRACE,
    timeout=timedelta(seconds=1),
    retry=horsies.Retry.none(),
    retention=horsies.Retention.days(7),
)
async def timeout_e2e_task(attempt: horsies.AsyncAttempt, seconds: float) -> horsies.TaskResult[str]:
    _ = attempt
    await asyncio.sleep(seconds)
    return horsies.Ok('finished')


@horsies.task(
    'e2e_db_target_task',
    execution=horsies.Execution.SHARED,
    queue=Q_ASYNC,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=10),
    retry=horsies.Retry.none(),
    retention=horsies.Retention.days(7),
)
async def e2e_db_target_task(attempt: horsies.AsyncAttempt, val: int) -> horsies.TaskResult[int]:
    _ = attempt
    return horsies.Ok(val * 10)


@horsies.database_step_task(
    'e2e_db_step_task',
    timeout=timedelta(seconds=10),
    retry=horsies.Retry.none(),
)
async def e2e_db_step_task(tx: horsies.AsyncCallerTransaction, x: int) -> horsies.TaskResult[dict[str, object]]:
    rows = await tx.connection.execute('SELECT $1::int + 7', (x,))
    # SAFETY: the executed SELECT on a plain connection returns its rows as a list of tuples
    rows_list = cast('list[tuple[object, ...]]', rows)
    assert len(rows_list) == 1
    # SAFETY: the one row of `SELECT $1::int + 7` holds one int column
    computed = int(cast('int', rows_list[0][0]))
    sent = await tx.now.send(e2e_db_target_task, computed)
    assert isinstance(sent, horsies.SentOnCommit), sent
    sent_text = sent.run.id.to_text()
    result: dict[str, object] = {'computed': computed, 'sent_task_id': sent_text}  # SAFETY: the result maps computed and sent id keys to an int and a str
    return horsies.Ok(result)


@horsies.durable_function(
    'e2e_db_step_flow',
    version=1,
    execution=horsies.Execution.SHARED,
    queue=Q_WF,
    deadline=timedelta(minutes=5),
    retention=horsies.Retention.days(7),
)
async def e2e_db_step_flow(ctx: horsies.AsyncWorkflowContext, x: int) -> horsies.WorkflowResult[dict[str, object]]:
    res = await ctx.run_database_step(e2e_db_step_task, x)
    assert isinstance(res, horsies.Completed), res
    return horsies.Ok(res.value)


EXTRA_RUNTIME_DEFS = horsies.Definitions(
    tasks=(ctx_isolation_task, fencing_retry_task, timeout_e2e_task, e2e_db_target_task, e2e_db_step_task),
    workflows=(e2e_db_step_flow,),
)


def _build_extra_runtime_app(*, with_notice_file: bool = False) -> horsies.AsyncHorsies:
    worker = horsies.Worker(
        'e2e-extra',
        shared_async=horsies.SharedAsyncProcesses(
            count=1,
            seats_per_process=4,
            max_drain_time=timedelta(seconds=5),
        ),
        isolated=horsies.IsolatedProcesses(count=1),
        workflows=horsies.WorkflowPolicy(wake_up_crash_limit=2),
        shutdown_wait_limit=timedelta(seconds=10),
    )
    app = _unwrap_app(horsies.AsyncHorsies.create(EXTRA_RUNTIME_DEFS, database=_db(), worker=worker))
    if with_notice_file:
        notice_path = environment.notice_marker_file()

        def _on_notice(ev: horsies.FeedEvent) -> None:
            if notice_path is not None:
                with pathlib.Path(notice_path).open('a', encoding='utf-8') as fh:
                    fh.write(f'{type(ev).__name__}\n')

        app.ops.on_notice(_on_notice)
    return app


def __getattr__(name: str) -> horsies.AsyncHorsies:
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
