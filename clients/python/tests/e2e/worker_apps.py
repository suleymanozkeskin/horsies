"""Worker app entry points loaded via `HORSIES_APP_LOCATOR` by live worker subprocesses in E2E tests."""

from __future__ import annotations

import asyncio
import contextvars
import importlib
import os
import pathlib
import sys
import time
from dataclasses import dataclass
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


@horsies.error('E2E_RETRYABLE')
@dataclass(frozen=True)
class E2eRetryableErr:
    attempt: int


@horsies.task(
    'fencing_retry_task',
    execution=horsies.Execution.shared_async(Q_ASYNC, cancel_grace=timedelta(seconds=1)),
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
        with pathlib.Path(log_path).open('a', encoding='utf-8') as fh:
            fh.write(f'{attempt.number}:{tok_a}\n')
    if attempt.number == 1:
        return horsies.Err(E2eRetryableErr(attempt=1))
    return horsies.Ok({'attempt': attempt.number, 'token': tok_a})


@horsies.task(
    'timeout_e2e_task',
    execution=horsies.Execution.isolated(
        Q_ISO,
        cancel_grace=timedelta(milliseconds=250),
        on_stop_request=horsies.OnStopRequest.KILL_AFTER_GRACE,
    ),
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
    execution=horsies.Execution.shared_async(Q_ASYNC, cancel_grace=timedelta(seconds=1)),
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
    rows = await tx.connection.execute('SELECT $1::int + 7', x)
    assert isinstance(rows, list) and len(rows) == 1
    computed = int(rows[0][0])  # type: ignore[arg-type]
    sent = await tx.send(e2e_db_target_task, computed)
    assert isinstance(sent, horsies.Ok), sent
    sent_text = sent.value.run.id.to_text() if isinstance(sent.value, horsies.Sent) else sent.value.to_text()
    return horsies.Ok({'computed': computed, 'sent_task_id': sent_text})


@horsies.durable_function(
    'e2e_db_step_flow',
    version=1,
    execution=horsies.WorkflowExecution.shared_async(Q_WF),
    deadline=timedelta(minutes=5),
    retention=horsies.Retention.days(7),
)
async def e2e_db_step_flow(ctx: horsies.AsyncWorkflowContext, x: int) -> horsies.WorkflowResult[dict[str, object]]:
    res = await ctx.run_database_step(e2e_db_step_task, x)
    assert isinstance(res, horsies.Ok), res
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
        notice_path = os.environ.get('HORSIES_NOTICE_MARKER_FILE', '')

        def _on_notice(ev: horsies.FeedEvent) -> None:
            if notice_path:
                with pathlib.Path(notice_path).open('a', encoding='utf-8') as fh:
                    fh.write(f'{type(ev).__name__}\n')

        app.ops.on_notice(_on_notice)
    return app


_V9_PY_TESTS_DIR = pathlib.Path(
    '/Users/suleyman/Desktop/Personal-Projects/task-lib/roadmap/durable-execution/redesign/api/v9/tests/python'
)


def build_v9_context_live_definitions() -> tuple[horsies.Definitions, Any, Any, Any, Any]:
    """Build runtime-valid v9 `test_context` definitions with tasks invoking frozen `attempt_calls` and `blocking_attempt`."""
    sys.dont_write_bytecode = True
    path_str = str(_V9_PY_TESTS_DIR)
    if path_str not in sys.path:
        sys.path.insert(0, path_str)
    fixtures = importlib.import_module('fixtures')
    ctx_mod = importlib.import_module('test_context')
    from tests.integration.test_v9_mechanism_tests_runtime import _build_runnable_definitions

    valid_defs, order_valid, batch_valid, notify_valid = _build_runnable_definitions(fixtures)
    ctx_mod.order = order_valid
    ctx_mod.batch = batch_valid

    @horsies.task(
        'v9_live_attempt_calls',
        execution=fixtures.SHARED,
        timeout=timedelta(seconds=15),
        retry=horsies.Retry.none(),
        retention=fixtures.DAYS_7,
        published=(fixtures.PROGRESS,),
    )
    async def v9_live_attempt_calls(attempt: horsies.AsyncAttempt, order_run_id_text: str) -> horsies.TaskResult[str]:
        parsed = horsies.WorkflowRunId.parse(order_run_id_text)
        assert isinstance(parsed, horsies.Ok), parsed
        order_ref = order_valid.ref(parsed.value)
        await ctx_mod.attempt_calls(attempt, fixtures.In(customer='live-async', amount=10), order_ref)
        return horsies.Ok('attempt_calls_ok')

    @horsies.task(
        'v9_live_blocking_attempt',
        execution=fixtures.THREADS,
        timeout=timedelta(seconds=15),
        retry=horsies.Retry.none(),
        retention=fixtures.DAYS_7,
        published=(fixtures.PROGRESS,),
    )
    def v9_live_blocking_attempt(attempt: horsies.Attempt, pay_run_id_text: str) -> horsies.TaskResult[str]:
        parsed = horsies.TaskRunId.parse(pay_run_id_text)
        assert isinstance(parsed, horsies.Ok), parsed
        pay_ref = fixtures.pay.ref(parsed.value)
        ctx_mod.blocking_attempt(attempt, fixtures.In(customer='live-blocking', amount=20), pay_ref)
        return horsies.Ok('blocking_attempt_ok')

    defs = horsies.Definitions(
        tasks=(
            fixtures.pay,
            fixtures.report,
            fixtures.convert,
            notify_valid,
            fixtures.record_payment,
            v9_live_attempt_calls,
            v9_live_blocking_attempt,
        ),
        workflows=(order_valid, fixtures.order_sync, batch_valid),
        schedules=valid_defs._schedules,  # type: ignore[attr-defined]
    )
    return defs, fixtures, order_valid, v9_live_attempt_calls, v9_live_blocking_attempt


def _build_v9_context_worker_app() -> horsies.AsyncHorsies:
    defs, _, _, _, _ = build_v9_context_live_definitions()
    worker = horsies.Worker(
        'v9-ctx-live',
        shared_async=horsies.SharedAsyncProcesses(
            count=1, seats_per_process=4, max_drain_time=timedelta(seconds=5)
        ),
        shared_thread=horsies.SharedThreadProcesses(
            count=1, seats_per_process=2, max_drain_time=timedelta(seconds=5)
        ),
        workflows=horsies.WorkflowPolicy(wake_up_crash_limit=2),
        shutdown_wait_limit=timedelta(seconds=10),
    )
    return _unwrap_app(horsies.AsyncHorsies.create(defs, database=_db(), worker=worker))


def __getattr__(name: str) -> Any:
    if name == 'runtime_modes_app':
        return _build_runtime_modes_app(with_hook=False)
    if name == 'hook_app':
        return _build_runtime_modes_app(with_hook=True)
    if name == 'repair_app':
        return _build_repair_app()
    if name == 'extra_runtime_app':
        return _build_extra_runtime_app(with_notice_file=False)
    if name == 'notice_app':
        return _build_extra_runtime_app(with_notice_file=True)
    if name == 'v9_context_worker_app':
        return _build_v9_context_worker_app()
    if name in (
        'quick_start_app',
        'keyed_send_app',
        'durable_order_app',
        'graph_fanout_app',
        'acme_billing_app',
    ):
        return _build_v9_program_app(name)
    raise AttributeError(name)
