# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario SCH-01: back office.

One scheduler (inside the worker) fires three schedules every 2 s:
- `rollup` fires the graph `daily_rollup` (one node, the task `rollup_node`), catch-up 1;
- `sync` fires the durable function `sync_accounts` (one step, the task `sync_step`), catch-up 2;
- `quota` fires the durable function `quota_check` under the run limit `sch01_quota` (one open run, `REFUSE`), catch-up
  1. Its step `quota_step` is limited too (`sch01_quota_step`, 3 open runs, `WAIT`). A run of `quota_check` with
  `hold=True` stands at the gate `quota_hold` in its step. `quota_check` has the run end hook `quota_report` (a durable
  function), which runs one step `report_step` per ended run.

Every task body applies one effect: `rollup`, `sync` and `quota` are keyed by the fire time of the schedule (or `hand`
for a run that the test starts), `report` by the id of the ended `quota_check` run.

The builder of `daily_rollup` also records the process that runs it, and the wake-ups of the graph are on the queue
`sch01_rollup`, so that a pause of that queue keeps a fired graph unbuilt.

`app_shared_async` is the worker app (locator `tests.e2e.scenarios.programs.back_office:app_shared_async`).
"""

from __future__ import annotations

import functools
import os
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final
from zoneinfo import ZoneInfo

import psycopg

import perennial
from tests import environment
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.helpers_g import worker_app_with_scheduler
from tests.e2e.scenarios.programs.common import BODY_TIMEOUT, GATED_BODY_TIMEOUT, Mode, facts_of, mixed_worker

UTC: Final = ZoneInfo('UTC')
EVERY: Final = timedelta(seconds=2)
SYNC_CATCH_UP: Final = 2
QUOTA_LIMIT_NAME: Final = 'sch01_quota'
QUOTA_HOLD_GATE: Final = 'quota_hold'
ROLLUP_QUEUE: Final = perennial.Queue('sch01_rollup', priority=50)
"""The queue of the `daily_rollup` wake-ups: a pause of it keeps a fired graph unbuilt."""
WORKFLOW_DEADLINE: Final = timedelta(minutes=10)
ISOLATED_PROCESSES: Final = 2
SEATS_PER_SHARED_PROCESS: Final = 8

QUOTA: Final = perennial.RunLimit(QUOTA_LIMIT_NAME, initial_max_open=1, when_full=perennial.WhenFull.REFUSE)
QUOTA_STEP: Final = perennial.RunLimit('sch01_quota_step', initial_max_open=3, when_full=perennial.WhenFull.WAIT)


@dataclass(frozen=True)
class Label:
    label: str


@dataclass(frozen=True)
class QuotaIn:
    label: str
    hold: bool


@dataclass(frozen=True)
class Done:
    label: str


@dataclass(frozen=True)
class ReportIn:
    ended_run: str


def fire_key(origin: perennial.Origin) -> str:
    """The effect key of a body: the fire time of the schedule that made the run, or `hand` for a run of the test."""
    match origin:
        case perennial.ScheduledFire(fire_time=fire_time):
            return fire_time.isoformat()
        case perennial.SentByCaller():
            return 'hand'
        case other:
            raise AssertionError(f'a run with the origin {other}')


@dataclass(frozen=True)
class Program:
    mode: Mode
    definitions: perennial.Definitions
    rollup_node: perennial.Task[Label, Done, Any]
    sync_step: perennial.Task[Label, Done, Any]
    quota_step: perennial.Task[QuotaIn, Done, Any]
    report_step: perennial.Task[ReportIn, Done, Any]
    daily_rollup: perennial.Graph[Label, Done]
    sync_accounts: perennial.DurableFunction[Label, Done, Any]
    quota_check: perennial.DurableFunction[QuotaIn, Done, Any]
    quota_report: perennial.DurableFunction[Any, Done, Any]


def create_rollup_builds(url: str) -> None:
    """Make the table of the graph build records. The test calls it before the first worker starts."""
    with psycopg.connect(url, autocommit=True) as conn:
        conn.execute('CREATE TABLE e2e_rollup_builds (label text NOT NULL, pid integer NOT NULL)')


def record_rollup_build(url: str, label: str, pid: int) -> None:
    """Record the process id that executed the `daily_rollup` graph builder."""
    with psycopg.connect(url, autocommit=True) as conn:
        conn.execute('INSERT INTO e2e_rollup_builds (label, pid) VALUES (%s, %s)', (label, pid))


def rollup_build_pids(url: str) -> list[tuple[str, int]]:
    with psycopg.connect(url, autocommit=True) as conn:
        rows = conn.execute('SELECT label, pid FROM e2e_rollup_builds ORDER BY ctid').fetchall()
        return [(str(label), int(pid)) for label, pid in rows]


@functools.cache
def program(mode: Mode) -> Program:
    assert mode is Mode.SHARED_ASYNC, 'SCH-01 runs on shared_async'
    execution = mode.execution

    @perennial.task('sch01_rollup_node', execution=execution, timeout=BODY_TIMEOUT)
    async def rollup_node(attempt: perennial.AsyncAttempt, value: Label) -> perennial.TaskResult[Done]:
        key = fire_key(attempt.root_origin)
        await ledger.record_start_async('rollup', key, facts_of(attempt))
        await ledger.apply_effect_async('rollup', key, facts_of(attempt))
        return perennial.Ok(Done(label=value.label))

    @perennial.task('sch01_sync_step', execution=execution, timeout=BODY_TIMEOUT)
    async def sync_step(attempt: perennial.AsyncAttempt, value: Label) -> perennial.TaskResult[Done]:
        key = fire_key(attempt.root_origin)
        await ledger.record_start_async('sync', key, facts_of(attempt))
        await ledger.apply_effect_async('sync', key, facts_of(attempt))
        return perennial.Ok(Done(label=value.label))

    @perennial.task('sch01_quota_step', execution=execution, timeout=GATED_BODY_TIMEOUT, run_limit=QUOTA_STEP)
    async def quota_step(attempt: perennial.AsyncAttempt, value: QuotaIn) -> perennial.TaskResult[Done]:
        key = fire_key(attempt.root_origin)
        await ledger.record_start_async('quota', key, facts_of(attempt))
        if value.hold:
            closed = await ledger.wait_gate_async(QUOTA_HOLD_GATE)
            if closed is not None:
                raise RuntimeError(f'quota {key}: the gate {closed.gate} was never opened')
        await ledger.apply_effect_async('quota', key, facts_of(attempt))
        return perennial.Ok(Done(label=value.label))

    @perennial.task('sch01_report_step', execution=execution, timeout=BODY_TIMEOUT)
    async def report_step(attempt: perennial.AsyncAttempt, value: ReportIn) -> perennial.TaskResult[Done]:
        await ledger.record_start_async('report', value.ended_run, facts_of(attempt))
        await ledger.apply_effect_async('report', value.ended_run, facts_of(attempt))
        return perennial.Ok(Done(label=value.ended_run))

    @perennial.graph(
        'sch01_daily_rollup', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
        check_inputs=(Label(label='check'),),
        queue=ROLLUP_QUEUE,
    )
    def daily_rollup(g: perennial.GraphBuilder, value: Label) -> perennial.GraphEnd[Done]:
        if value.label != 'check':
            record_rollup_build(environment.required_variable(ledger.DATABASE_URL_VARIABLE), value.label, os.getpid())
        roll = g.task('roll', rollup_node, Label(label=value.label))
        return g.end(output=roll, completes_when=perennial.AllOf(roll))

    @perennial.durable_function('sch01_sync_accounts', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
    async def sync_accounts(ctx: perennial.AsyncWorkflowContext, value: Label) -> perennial.WorkflowResult[Done]:
        match await ctx.run_step(sync_step, Label(label=value.label)):
            case perennial.Completed(done):
                return perennial.Ok(done)
            case perennial.NotCompleted() as failed:
                return failed

    @perennial.durable_function('sch01_quota_report', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
    async def quota_report(
        ctx: perennial.AsyncWorkflowContext, value: perennial.RunEndHookInput[QuotaIn, Done, Any]
    ) -> perennial.WorkflowResult[Done, Any]:
        match await ctx.run_step(report_step, ReportIn(ended_run=value.run.id.to_text())):
            case perennial.Completed(done):
                return perennial.Ok(done)
            case perennial.NotCompleted() as failed:
                return failed

    @perennial.durable_function(
        'sch01_quota_check', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), run_limit=QUOTA,
        end_hooks=(perennial.EndHook.workflow(quota_report),),
    )
    async def quota_check(ctx: perennial.AsyncWorkflowContext, value: QuotaIn) -> perennial.WorkflowResult[Done]:
        match await ctx.run_step(quota_step, value):
            case perennial.Completed(done):
                return perennial.Ok(done)
            case perennial.NotCompleted() as failed:
                return failed

    schedules = (
        perennial.Schedule(
            'rollup', daily_rollup, Label(label='rollup'), pattern=perennial.SchedulePattern.interval(EVERY),
            timezone=UTC, catch_up=1,
        ),
        perennial.Schedule(
            'sync', sync_accounts, Label(label='sync'), pattern=perennial.SchedulePattern.interval(EVERY),
            timezone=UTC, catch_up=SYNC_CATCH_UP,
        ),
        perennial.Schedule(
            'quota', quota_check, QuotaIn(label='quota', hold=False), pattern=perennial.SchedulePattern.interval(EVERY),
            timezone=UTC, catch_up=1,
        ),
    )
    definitions = perennial.Definitions(
        tasks=(rollup_node, sync_step, quota_step, report_step),
        workflows=(daily_rollup, sync_accounts, quota_check, quota_report), schedules=perennial.ScheduleSet('test', schedules),
    )
    return Program(
        mode=mode, definitions=definitions, rollup_node=rollup_node, sync_step=sync_step, quota_step=quota_step,
        report_step=report_step, daily_rollup=daily_rollup, sync_accounts=sync_accounts, quota_check=quota_check,
        quota_report=quota_report,
    )


def _app(mode: Mode) -> perennial.AsyncPerennial:
    worker = mixed_worker('sch01-shared-async', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS)
    return worker_app_with_scheduler(program(mode).definitions, worker)


def __getattr__(name: str) -> perennial.AsyncPerennial:
    if name == 'app_shared_async':
        return _app(Mode.SHARED_ASYNC)
    raise AttributeError(name)
