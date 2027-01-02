"""Scenario OBS-01: a blocked run and a refused fire, on a worker with a metrics endpoint.

The durable function `obs01_broken` raises in its body, so its first wake-up quarantines its run. The interval schedule
`obs01_held_tick` (every 2 s) starts the task `obs01_held`, which holds the one place of the run limit
`obs01_held_place` (REFUSE) at a gate, so every later fire is refused while the gate is closed.
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Final, Never
from zoneinfo import ZoneInfo

import perennial
from tests import environment
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import GATED_BODY_TIMEOUT, facts_of, mixed_worker

METRICS_PORT_VARIABLE: Final = 'PERENNIAL_METRICS_PORT'
SCHEDULE: Final = 'obs01_held_tick'
HELD_GATE: Final = 'obs01_held'
WORKFLOW_DEADLINE: Final = timedelta(minutes=5)


@dataclass(frozen=True)
class Label:
    label: str


@dataclass(frozen=True)
class Done:
    label: str


@dataclass(frozen=True)
class Program:
    definitions: perennial.Definitions
    broken: perennial.DurableFunction[Label, Done, Never]
    held: perennial.Task[Label, Done, Never]


@functools.cache
def program() -> Program:
    execution = perennial.Execution.SHARED

    @perennial.task(
        'obs01_held',
        execution=execution,
        timeout=GATED_BODY_TIMEOUT,
        run_limit=perennial.RunLimit('obs01_held_place', initial_max_open=1, when_full=perennial.WhenFull.REFUSE),
    )
    async def held(attempt: perennial.AsyncAttempt, value: Label) -> perennial.TaskResult[Done]:
        await ledger.record_start_async('obs01_held', value.label, facts_of(attempt))
        closed = await ledger.wait_gate_async(HELD_GATE)
        if closed is not None:
            raise RuntimeError(f'obs01_held: the gate {closed.gate} was never opened')
        return perennial.Ok(Done(label=value.label))

    @perennial.durable_function('obs01_broken', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
    async def broken(ctx: perennial.AsyncWorkflowContext, value: Label) -> perennial.WorkflowResult[Done]:
        _ = ctx
        raise RuntimeError(f'obs01_broken always raises ({value.label})')

    schedule = perennial.Schedule(
        SCHEDULE,
        held,
        Label(label='tick'),
        pattern=perennial.SchedulePattern.interval(timedelta(seconds=2)),
        timezone=ZoneInfo('UTC'),
        catch_up=1,
    )
    return Program(
        definitions=perennial.Definitions(tasks=(held,), workflows=(broken,), schedules=perennial.ScheduleSet('test', (schedule,))),
        broken=broken,
        held=held,
    )


def _app() -> perennial.AsyncPerennial:
    port_text = environment.optional_variable(METRICS_PORT_VARIABLE)
    created = perennial.AsyncPerennial.create(
        program().definitions,
        database=perennial.Database(url=environment.required_variable(ledger.DATABASE_URL_VARIABLE)),
        worker=mixed_worker('obs01-blocked', isolated=1, shared_seats=4),
        scheduler=perennial.Scheduler(check_interval=timedelta(seconds=1)),
        telemetry=perennial.Telemetry(metrics=None if port_text is None else perennial.MetricsEndpoint(port=int(port_text))),
    )
    assert isinstance(created, perennial.Ok), created
    return created.value


def __getattr__(name: str) -> perennial.AsyncPerennial:
    match name:
        case 'app_shared_async':
            return _app()
        case _:
            raise AttributeError(name)
