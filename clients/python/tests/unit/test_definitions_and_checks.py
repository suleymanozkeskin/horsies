"""Unit tests for v9 definitions, schedules, retry/limit rules, and static `horsies.check`."""

from __future__ import annotations

import random
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import horsies
import horsies._core as _core


@horsies.error('TRANSIENT_UPSTREAM')
@dataclass(frozen=True)
class _UpstreamErr:
    detail: str


@horsies.signal('order.approved', buffer_limit=4)
@dataclass(frozen=True)
class _Approved(horsies.Signal[bool]):
    by: str


@dataclass(frozen=True)
class _JobInput:
    tenant_id: str
    value: int


def test_task_and_workflow_definitions_and_checks() -> None:
    """Valid task, database step, durable function, graph, and schedule pass `horsies.check` without starting core."""
    q = horsies.Queue('work', priority=2, cap=horsies.Cap.at_most(10))
    limit = horsies.RunLimit('per_tenant', initial_max_open=5, when_full=horsies.WhenFull.WAIT)
    keyed = limit.per_key(lambda x: x.tenant_id, field='tenant_id')
    progress = horsies.PublishedValue('progress', int)

    @horsies.task(
        'compute',
        execution=horsies.Execution.shared_async(q, cancel_grace=timedelta(seconds=2)),
        timeout=timedelta(seconds=30),
        retry=horsies.Retry.exponential(
            max_attempts=3,
            base=timedelta(milliseconds=1500),
            max_delay=timedelta(seconds=30),
            jitter_pct=15,
            on=(_UpstreamErr, *horsies.PROCESS_LOSS_CODES),
        ),
        retention=horsies.Retention.days(7),
        run_limit=keyed,
        published=(progress,),
    )
    async def compute(attempt: horsies.AsyncAttempt, data: _JobInput) -> horsies.TaskResult[int, _UpstreamErr]:
        _ = attempt
        return horsies.Ok(data.value + 1)

    @horsies.database_step_task(
        'record_row',
        timeout=timedelta(seconds=10),
        retry=horsies.Retry.none(),
    )
    async def record_row(tx: horsies.AsyncCallerTransaction, data: _JobInput) -> horsies.TaskResult[int]:
        _ = tx
        return horsies.Ok(data.value)

    @horsies.durable_function(
        'order_flow',
        version=1,
        execution=horsies.WorkflowExecution.shared_async(q),
        deadline=timedelta(minutes=10),
        retention=horsies.Retention.forever(),
        signals=(_Approved,),
        waits_on=(compute, record_row),
        published=(progress,),
    )
    async def order_flow(ctx: horsies.AsyncWorkflowContext, data: _JobInput) -> horsies.WorkflowResult[int, _UpstreamErr]:
        _ = ctx
        return horsies.Ok(data.value)

    @horsies.graph(
        'fan_graph',
        version=1,
        execution=horsies.WorkflowExecution.shared_async(q),
        deadline=timedelta(minutes=10),
        retention=horsies.Retention.days(14),
        check_inputs=(_JobInput(tenant_id='t1', value=10),),
    )
    def fan_graph(b: horsies.GraphBuilder, data: _JobInput) -> horsies.GraphEnd[int]:
        n1 = b.task('step1', compute, data, deadline=horsies.Deadline.first_attempt(timedelta(minutes=5)))
        return b.end(output=n1, completes_when=horsies.AllOf(n1))

    sched = horsies.Schedule(
        'nightly',
        target=compute,
        input=_JobInput(tenant_id='t1', value=1),
        pattern=horsies.SchedulePattern.daily(hour=3, minute=0),
        timezone=ZoneInfo('UTC'),
        catch_up=1,
    )

    defs = horsies.Definitions(
        tasks=(compute, record_row),
        workflows=(order_flow, fan_graph),
        schedules=(sched,),
    )
    res = horsies.check(defs)
    assert isinstance(res, horsies.Ok), res
    assert isinstance(res.value, horsies.CheckPassed)
    assert res.value.definitions >= 4
    assert res.value.builders_run == 1


def test_once_deadline_retry_and_run_limits() -> None:
    """`Once`, `Deadline`, `Retry`, and `RunLimit` preserve exact microsecond durations and options."""
    o_win = horsies.Once('k1', keep=timedelta(milliseconds=250))
    o_forever = horsies.Once.forever('k2')
    assert o_win._keep == timedelta(milliseconds=250)  # pyright: ignore[reportPrivateUsage]
    assert o_forever._keep is None  # pyright: ignore[reportPrivateUsage]

    d_first = horsies.Deadline.first_attempt(timedelta(seconds=5))
    d_every = horsies.Deadline.every_attempt(datetime(2027, 1, 1, tzinfo=timezone.utc))
    assert d_first._scope == 'FIRST_ATTEMPT'  # pyright: ignore[reportPrivateUsage]
    assert d_every._scope == 'EVERY_ATTEMPT'  # pyright: ignore[reportPrivateUsage]

    r_fixed = horsies.Retry.fixed(
        max_attempts=4,
        delay=timedelta(seconds=1, milliseconds=250),
        on=(_UpstreamErr,),
        jitter_pct=25,
    )
    assert r_fixed._delay == timedelta(seconds=1, milliseconds=250)  # pyright: ignore[reportPrivateUsage]
    assert r_fixed._jitter_pct == 25  # pyright: ignore[reportPrivateUsage]

    rl = horsies.RunLimit(
        'cap',
        initial_max_open=2,
        when_full=horsies.WhenFull.REFUSE,
        place_reuse_delay=timedelta(seconds=3),
    )
    assert rl.per_creating_run()._scope == 'CREATING_RUN'  # pyright: ignore[reportPrivateUsage]


def test_schedule_patterns_and_fire_times() -> None:
    """All schedule patterns compute fire times via the Rust bridge and refuse invalid cron/timezone."""
    start = datetime(2026, 1, 5, 0, 0, tzinfo=timezone.utc)
    end = datetime(2026, 1, 15, 0, 0, tzinfo=timezone.utc)
    utc = ZoneInfo('UTC')

    patterns = [
        horsies.SchedulePattern.interval(timedelta(minutes=30)),
        horsies.SchedulePattern.hourly(minute=15),
        horsies.SchedulePattern.daily(hour=9, minute=0),
        horsies.SchedulePattern.weekly(
            days=frozenset({horsies.Weekday.MONDAY, horsies.Weekday.FRIDAY}), hour=9, minute=0
        ),
        horsies.SchedulePattern.monthly(day=10, hour=8, minute=30),
        horsies.SchedulePattern.cron('0 9 * * 1-5'),
    ]
    for pat in patterns:
        res = pat.fire_times(utc, start, end, limit=3)
        assert isinstance(res, horsies.Ok), (pat, res)
        assert len(res.value) >= 1
        assert all(dt.tzinfo is not None for dt in res.value)

    bad = horsies.SchedulePattern.cron('not a valid cron').fire_times(utc, start, end, limit=3)
    assert isinstance(bad, horsies.InvalidCall)


def test_check_reports_multiple_problems() -> None:
    """`horsies.check` reports duplicate names, undeclared retry codes, and non-wire types together."""
    q = horsies.Queue('q', priority=1)

    class _NonWire:
        pass

    @horsies.task(
        'dup_task',
        execution=horsies.Execution.shared_async(q, cancel_grace=timedelta(seconds=1)),
        timeout=timedelta(seconds=10),
        retry=horsies.Retry.fixed(max_attempts=2, delay=timedelta(seconds=1), on=(_UpstreamErr,)),
        retention=horsies.Retention.days(1),
    )
    async def t1(attempt: horsies.AsyncAttempt, bad: _NonWire) -> horsies.TaskResult[str]:
        _ = attempt, bad
        return horsies.Ok('ok')

    @horsies.task(
        'dup_task',
        execution=horsies.Execution.shared_async(q, cancel_grace=timedelta(seconds=1)),
        timeout=timedelta(seconds=10),
        retry=horsies.Retry.none(),
        retention=horsies.Retention.days(1),
    )
    async def t2(attempt: horsies.AsyncAttempt, x: str) -> horsies.TaskResult[str]:
        _ = attempt
        return horsies.Ok(x)

    res = horsies.check(horsies.Definitions(tasks=(t1, t2)))
    assert isinstance(res, horsies.InvalidConfig)
    codes = {p.code for p in res.problems}
    assert horsies.CheckProblemCode.TYPE_CANNOT_CROSS_WIRE in codes
    assert horsies.CheckProblemCode.TASK_NAME_REPEATED in codes


def test_graph_builder_and_durable_body_checks() -> None:
    """Durable AST scan flags non-deterministic calls (`time.time`, `random.random`) and graph builder validates graphs."""
    q = horsies.Queue('q', priority=1)

    @horsies.durable_function(
        'nondet_wf',
        version=1,
        execution=horsies.WorkflowExecution.shared_async(q),
        deadline=timedelta(minutes=5),
        retention=horsies.Retention.days(1),
    )
    async def nondet_wf(ctx: horsies.AsyncWorkflowContext, x: int) -> horsies.WorkflowResult[int]:
        _ = ctx
        _t = time.time()
        _r = random.random()
        return horsies.Ok(x + int(_t * 0) + int(_r * 0))

    res = horsies.check(horsies.Definitions(workflows=(nondet_wf,)))
    assert isinstance(res, horsies.InvalidConfig)
    codes = {p.code for p in res.problems}
    assert horsies.CheckProblemCode.DURABLE_BODY_READS_CLOCK in codes
    assert horsies.CheckProblemCode.DURABLE_BODY_READS_RANDOMNESS in codes
    assert _core.protocol_numbers().protocol_version >= 14
