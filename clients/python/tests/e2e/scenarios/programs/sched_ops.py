# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario SCH-02: schedule operations.

Code schedules: `tick` (the task `tick`, every 1 s) and `nightly` (the graph `nightly_graph`, every 2 s, catch-up 2).
The data schedule `audit` (the durable function `audit`) is made, changed and removed at run time. Every body applies
one effect keyed by the fire time of the schedule that made its run (`root_origin`), so a fire time that made two runs
shows as a repeated effect.

`app_shared_async` is the worker app (locator `tests.e2e.scenarios.programs.sched_ops:app_shared_async`).
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final, Never
from zoneinfo import ZoneInfo

import horsies
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.helpers_g import worker_app_with_scheduler
from tests.e2e.scenarios.programs.common import BODY_TIMEOUT, Mode, facts_of, mixed_worker

UTC: Final = ZoneInfo('UTC')
TICK_EVERY: Final = timedelta(seconds=1)
NIGHTLY_EVERY: Final = timedelta(seconds=2)
NIGHTLY_CATCH_UP: Final = 2
TICK_CATCH_UP: Final = 3
AUDIT_FIRST_EVERY: Final = timedelta(seconds=1)
AUDIT_CHANGED_EVERY: Final = timedelta(seconds=3600)
WORKFLOW_DEADLINE: Final = timedelta(minutes=10)
ISOLATED_PROCESSES: Final = 2
SEATS_PER_SHARED_PROCESS: Final = 8


@dataclass(frozen=True)
class Label:
    label: str


@dataclass(frozen=True)
class Done:
    label: str


def fire_key(origin: horsies.Origin) -> str:
    """The effect key of a run made by a schedule: its fire time."""
    match origin:
        case horsies.ScheduledFire(fire_time=fire_time):
            return fire_time.isoformat()
        case other:
            raise AssertionError(f'a scheduled run with the origin {other}')


@dataclass(frozen=True)
class Program:
    mode: Mode
    definitions: horsies.Definitions
    tick: horsies.Task[Label, Done, Any]
    roll_node: horsies.Task[Label, Done, Any]
    audit_step: horsies.Task[Label, Done, Any]
    nightly_graph: horsies.Graph[Label, Done]
    audit: horsies.DurableFunction[Label, Done, Any]


def _body(effect: str, name: str, execution: horsies.Execution) -> horsies.Task[Label, Done, Never]:
    @horsies.task(name, execution=execution, timeout=BODY_TIMEOUT)
    async def body(attempt: horsies.AsyncAttempt, value: Label) -> horsies.TaskResult[Done]:
        key = fire_key(attempt.root_origin)
        await ledger.record_start_async(effect, key, facts_of(attempt))
        await ledger.apply_effect_async(effect, key, facts_of(attempt))
        return horsies.Ok(Done(label=value.label))

    return body


@functools.cache
def program(mode: Mode) -> Program:
    assert mode is Mode.SHARED_ASYNC, 'SCH-02 runs on shared_async'
    execution = mode.execution
    tick = _body('tick', 'sch02_tick', execution)
    roll_node = _body('nightly', 'sch02_roll', execution)
    audit_step = _body('audit', 'sch02_audit_step', execution)

    @horsies.graph(
        'sch02_nightly_graph', version=1, execution=execution, deadline=WORKFLOW_DEADLINE,
        check_inputs=(Label(label='check'),),
    )
    def nightly_graph(g: horsies.GraphBuilder, value: Label) -> horsies.GraphEnd[Done]:
        roll = g.task('roll', roll_node, Label(label=value.label))
        return g.end(output=roll, completes_when=horsies.AllOf(roll))

    @horsies.durable_function('sch02_audit', version=1, execution=execution, deadline=WORKFLOW_DEADLINE)
    async def audit(ctx: horsies.AsyncWorkflowContext, value: Label) -> horsies.WorkflowResult[Done]:
        match await ctx.run_step(audit_step, Label(label=value.label)):
            case horsies.Completed(done):
                return horsies.Ok(done)
            case horsies.NotCompleted() as failed:
                return failed

    schedules = (
        horsies.Schedule(
            'tick', tick, Label(label='tick'), pattern=horsies.SchedulePattern.interval(TICK_EVERY), timezone=UTC,
            catch_up=TICK_CATCH_UP,
        ),
        horsies.Schedule(
            'nightly', nightly_graph, Label(label='nightly'), pattern=horsies.SchedulePattern.interval(NIGHTLY_EVERY),
            timezone=UTC, catch_up=NIGHTLY_CATCH_UP,
        ),
    )
    definitions = horsies.Definitions(
        tasks=(tick, roll_node, audit_step), workflows=(nightly_graph, audit), schedules=horsies.ScheduleSet('test', schedules)
    )
    return Program(
        mode=mode, definitions=definitions, tick=tick, roll_node=roll_node, audit_step=audit_step,
        nightly_graph=nightly_graph, audit=audit,
    )


def _app(mode: Mode) -> horsies.AsyncHorsies:
    worker = mixed_worker('sch02-shared-async', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS)
    return worker_app_with_scheduler(program(mode).definitions, worker)


def __getattr__(name: str) -> horsies.AsyncHorsies:
    if name == 'app_shared_async':
        return _app(Mode.SHARED_ASYNC)
    raise AttributeError(name)
