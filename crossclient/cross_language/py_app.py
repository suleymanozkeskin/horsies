"""The Python side of the cross-language boundary tests.

Commands (the database URL comes from ``PERENNIAL_XLANG_DATABASE_URL``):

- ``worker``: serve the worker and scheduler until a stop signal. A refusal exits 3 and prints
  ``REFUSAL <code> <detail>``.
- ``send``: send ``xlang_task`` and print ``RUN_ID <id>``.
- ``start``: start ``xlang_workflow`` and print ``RUN_ID <id>``.
- ``read <task run id>``: call ``app.state`` and ``app.wait`` on the run and print ``STATE ...`` and
  ``WAIT ...`` with the refusal code when the call is refused.
"""

from __future__ import annotations

import asyncio
import os
import sys
from dataclasses import dataclass
from datetime import timedelta
from typing import Any
from zoneinfo import ZoneInfo

import perennial


@dataclass(frozen=True)
class XlangValue:
    value: int


def _definitions() -> Any:
    import perennial

    @perennial.task(
        'xlang_task',
        execution=perennial.Execution.SHARED,
        timeout=timedelta(seconds=30),
        retry=perennial.Retry.none(),
        retention=perennial.Retention.days(1),
    )
    async def task(
        attempt: perennial.AsyncAttempt, value: XlangValue
    ) -> perennial.TaskResult[XlangValue]:
        _ = attempt
        return perennial.Ok(value)

    @perennial.durable_function(
        'xlang_workflow',
        version=1,
        execution=perennial.Execution.SHARED,
        deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
        retention=perennial.Retention.days(1),
    )
    async def workflow(
        ctx: perennial.AsyncWorkflowContext, value: XlangValue
    ) -> perennial.WorkflowResult[XlangValue]:
        _ = ctx
        return perennial.Ok(value)

    schedule = perennial.Schedule(
        'xlang_schedule',
        task,
        XlangValue(10),
        pattern=perennial.SchedulePattern.interval(timedelta(hours=1)),
        timezone=ZoneInfo('UTC'),
        catch_up=1,
    )
    definitions = perennial.Definitions(
        tasks=(task,), workflows=(workflow,), schedules=perennial.ScheduleSet('test', (schedule,))
    )
    return definitions, task, workflow, XlangValue


def _database_url() -> str:
    value = os.environ.get('PERENNIAL_XLANG_DATABASE_URL', '')
    if not value:
        raise SystemExit('PERENNIAL_XLANG_DATABASE_URL is not set')
    return value


def _code_of(reason: Any) -> str:
    code = getattr(reason, 'code', None)
    return str(getattr(code, 'value', code))


def _detail_of(reason: Any) -> str:
    return str(getattr(reason, 'detail', reason))


def _reason_of(outcome: Any) -> Any:
    reason = getattr(outcome, 'reason', None)
    if reason is None:
        reason = getattr(outcome, 'error', None)
    return reason


def _print_refusal(outcome: Any) -> None:
    reason = _reason_of(outcome)
    print(f'REFUSAL {_code_of(reason)} {_detail_of(reason)}', flush=True)


def _worker_app() -> Any:
    import perennial

    definitions, _, _, _ = _definitions()
    created = perennial.AsyncPerennial.create(
        definitions,
        database=perennial.Database(url=_database_url()),
        worker=perennial.Worker(
            'xlang-worker',
            shared_async=perennial.SharedAsyncProcesses(
                count=1, seats_per_process=1, max_drain_time=timedelta(seconds=5)
            ),
            workflows=perennial.WorkflowPolicy(wake_up_crash_limit=3),
            shutdown_wait_limit=timedelta(seconds=10),
        ),
        scheduler=perennial.Scheduler(check_interval=timedelta(seconds=1)),
    )
    if not isinstance(created, perennial.Ok):
        raise SystemExit(f'create refused: {created!r}')
    return created.value


async def _worker() -> int:
    import perennial

    async with _worker_app() as app:
        stopped = await app.serve()
    if isinstance(stopped, perennial.Ok):
        print('SERVE_OK', flush=True)
        return 0
    _print_refusal(stopped)
    return 3


def _sender_app() -> Any:
    import perennial

    definitions, _, _, _ = _definitions()
    created = perennial.AsyncPerennial.create(
        definitions, database=perennial.Database(url=_database_url())
    )
    if not isinstance(created, perennial.Ok):
        raise SystemExit(f'create refused: {created!r}')
    return created.value


async def _send() -> int:
    import perennial

    _, task, _, value_type = _definitions()
    async with _sender_app() as app:
        outcome = await app.send(task, value_type(10))
    if isinstance(outcome, perennial.Sent):
        print(f'RUN_ID {outcome.run.id.to_text()}', flush=True)
        return 0
    _print_refusal(outcome)
    return 3


async def _start() -> int:
    import perennial

    _, _, workflow, value_type = _definitions()
    async with _sender_app() as app:
        outcome = await app.start(workflow, value_type(10))
    if isinstance(outcome, perennial.Started):
        print(f'RUN_ID {outcome.run.id.to_text()}', flush=True)
        return 0
    _print_refusal(outcome)
    return 3


def _outcome_line(label: str, outcome: Any, success: str) -> None:
    reason = _reason_of(outcome)
    if reason is None:
        print(f'{label} {success}', flush=True)
    else:
        print(f'{label} {_code_of(reason)} {_detail_of(reason)}', flush=True)


async def _read(run_text: str) -> int:
    import perennial

    _, task, _, _ = _definitions()
    parsed = perennial.TaskRunId.parse(run_text)
    if not isinstance(parsed, perennial.Ok):
        raise SystemExit(f'run id refused: {parsed!r}')
    ref = task.ref(parsed.value)
    async with _sender_app() as app:
        state = await app.state(ref)
        waited = await app.wait(ref, max_wait=timedelta(seconds=1))
    _outcome_line('STATE', state, 'FOUND')
    _outcome_line(
        'WAIT',
        waited,
        type(waited).__name__.upper(),
    )
    return 0


def main(argv: list[str]) -> int:
    match argv:
        case ['worker']:
            return asyncio.run(_worker())
        case ['send']:
            return asyncio.run(_send())
        case ['start']:
            return asyncio.run(_start())
        case ['read', run_text]:
            return asyncio.run(_read(run_text))
        case _:
            print(
                'usage: py_app.py worker|send|start|read <id>', file=sys.stderr, flush=True
            )
            return 2


if __name__ == '__main__':
    raise SystemExit(main(sys.argv[1:]))
