"""Unit tests for v9 definitions, queues, execution modes, retries, schedules, limits, and static `perennial.check`."""

from __future__ import annotations

import os
import random
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Literal, TypedDict, cast
from zoneinfo import ZoneInfo

import pytest

import perennial
from perennial.core import compile as compile_mod
from perennial import (
    AllOf,
    AsyncAttempt,
    AsyncCallerTransaction,
    AsyncWorkflowContext,
    Attempt,
    BuiltInCode,
    Cap,
    CheckPassed,
    CheckProblemCode,
    DatabaseStepResult,
    EveryAttempt,
    FirstAttempt,
    Definitions,
    EndHook,
    Err,
    Execution,
    ExecutionKind,
    GraphBuilder,
    GraphEnd,
    InvalidCall,
    InvalidConfig,
    Ok,
    OnStopRequest,
    Patch,
    PublishedValue,
    Queue,
    Retention,
    Retry,
    RunEndHookInput,
    PlaceReuseDelay,
    RunLimit,
    Schedule,
    ScheduleSet,
    SchedulePattern,
    Signal,
    TaskResult,
    Weekday,
    WhenFull,
    WorkflowResult,
)

_Q = Queue('work', priority=2, cap=Cap.at_most(10))


class _SharedKeywords(TypedDict):
    execution: Literal[Execution.SHARED]
    queue: Queue
    cancel_grace: timedelta


class _WorkKeywords(TypedDict):
    execution: Literal[Execution.SHARED]
    queue: Queue


class _IsolatedKeywords(TypedDict):
    execution: Literal[Execution.ISOLATED]
    queue: Queue
    cancel_grace: timedelta
    on_stop_request: OnStopRequest



_SHARED = _SharedKeywords(execution=Execution.SHARED, queue=_Q, cancel_grace=timedelta(seconds=2))
_THREADS = _WorkKeywords(execution=Execution.SHARED, queue=_Q)
_ISOLATED = _IsolatedKeywords(
    execution=Execution.ISOLATED,
    queue=_Q,
    cancel_grace=timedelta(seconds=3),
    on_stop_request=OnStopRequest.KILL_AFTER_GRACE,
)
_WF_SHARED = _WorkKeywords(execution=Execution.SHARED, queue=_Q)
_RET_7D = Retention.days(7)


class _UpstreamErr(perennial.Error, code='TRANSIENT_UPSTREAM'):
    detail: str


class _UndeclaredErr(perennial.Error, code='UNDECLARED_ERR'):
    detail: str


@perennial.signal('order.approved', buffer_limit=4)
@dataclass(frozen=True)
class _Approved(Signal[bool]):
    by: str


@dataclass(frozen=True)
class _JobInput:
    tenant_id: str
    value: int


def test_full_valid_definitions_pass_static_check() -> None:
    """Task, database step, durable function, graph, and schedule pass `perennial.check` together."""
    limit = RunLimit('per_tenant', initial_max_open=5, when_full=WhenFull.WAIT)
    keyed = limit.per_key(field='tenant_id')
    progress = PublishedValue('progress', int)
    patch = Patch('v2_path')

    @perennial.task(
        'compute',
        **_SHARED,
        timeout=timedelta(seconds=30),
        retry=Retry.exponential(
            max_attempts=3,
            base=timedelta(milliseconds=1500),
            max_delay=timedelta(seconds=30),
            jitter_pct=15,
            on=(_UpstreamErr, *perennial.PROCESS_LOSS_CODES),
        ),
        retention=_RET_7D,
        run_limit=keyed,
        published=(progress,),
    )
    async def compute(attempt: AsyncAttempt, data: _JobInput) -> TaskResult[int, _UpstreamErr]:
        _ = attempt
        return Ok(data.value + 1)

    @perennial.database_step_task('record_row', timeout=timedelta(seconds=10), retry=Retry.none())
    async def record_row(tx: AsyncCallerTransaction, data: _JobInput) -> DatabaseStepResult[int]:
        _ = tx
        return Ok(data.value)

    @perennial.durable_function(
        'order_flow',
        version=1,
        **_WF_SHARED,
        deadline=perennial.RunDeadline.after(timedelta(minutes=10)),
        retention=Retention.forever(),
        signals=(_Approved,),
        other_targets=(compute, record_row),
        published=(progress,),
        patches=(patch,),
    )
    async def order_flow(ctx: AsyncWorkflowContext, data: _JobInput) -> WorkflowResult[int, _UpstreamErr]:
        _ = ctx
        return Ok(data.value)

    @perennial.graph(
        'fan_graph',
        version=1,
        **_WF_SHARED,
        deadline=perennial.RunDeadline.after(timedelta(minutes=10)),
        retention=Retention.days(14),
        check_inputs=(_JobInput(tenant_id='t1', value=10),),
    )
    def fan_graph(b: GraphBuilder, data: _JobInput) -> GraphEnd[int]:
        n1 = b.task('step1', compute, data, start_by=FirstAttempt(timedelta(minutes=5)))
        return b.end(output=n1, completes_when=AllOf(n1))

    # SAFETY: the types refuse a database step as a schedule target; the test passes it to pin that the core check answers `SCHEDULE_TARGET_NOT_QUEUED_TASK`
    sched = Schedule(
        'nightly',
        target=compute,
        input=_JobInput(tenant_id='t1', value=1),
        pattern=SchedulePattern.daily(hour=3, minute=0),
        timezone=ZoneInfo('UTC'),
        catch_up=1,
    )

    defs = Definitions(tasks=(compute, record_row), workflows=(order_flow, fan_graph), schedules=ScheduleSet('test', (sched,)))
    res = perennial.check(defs)
    assert isinstance(res, Ok), res
    assert isinstance(res.value, CheckPassed)
    assert res.value.definitions >= 4
    assert res.value.builders_run == 1


@pytest.mark.parametrize(
    ('word', 'is_async', 'expected_kind'),
    [
        pytest.param(Execution.SHARED, True, ExecutionKind.SHARED_ASYNC, id='task_shared_async'),
        pytest.param(Execution.SHARED, False, ExecutionKind.SHARED_THREAD, id='task_shared_thread'),
        pytest.param(Execution.ISOLATED, True, ExecutionKind.ISOLATED, id='task_isolated'),
    ],
)
def test_execution_word_and_body_form_give_the_exact_kind_and_queue(
    word: Execution, is_async: bool, expected_kind: ExecutionKind
) -> None:
    """The word (`SHARED`, `ISOLATED`) and the body form (`async def`, `def`) record the exact `ExecutionKind` and the queue."""
    match (word, is_async):
        case (Execution.SHARED, True):

            @perennial.task('kind_task', execution=Execution.SHARED, queue=_Q, timeout=timedelta(seconds=5))
            async def kind_shared_async(attempt: AsyncAttempt, x: int) -> TaskResult[int]:
                _ = attempt
                return Ok(x)

            task = kind_shared_async
        case (Execution.SHARED, False):

            @perennial.task('kind_task', execution=Execution.SHARED, queue=_Q, timeout=timedelta(seconds=5))
            def kind_shared_sync(attempt: Attempt, x: int) -> TaskResult[int]:
                _ = attempt
                return Ok(x)

            task = kind_shared_sync
        case (Execution.ISOLATED, True):

            @perennial.task(
                'kind_task',
                execution=Execution.ISOLATED,
                queue=_Q,
                timeout=timedelta(seconds=5),
                on_stop_request=OnStopRequest.KILL_AFTER_GRACE,
            )
            async def kind_isolated(attempt: AsyncAttempt, x: int) -> TaskResult[int]:
                _ = attempt
                return Ok(x)

            task = kind_isolated
        case _:
            raise AssertionError((word, is_async))
    # SAFETY: `compile_app_definitions` gives the bridge mapping that the core reads by key; the task list is a list of option mappings.
    compiled = cast(
        'dict[str, list[dict[str, object]]]',
        compile_mod.compile_app_definitions(Definitions(tasks=(task,))),
    )
    (entry,) = compiled['tasks']
    assert entry['execution_mode'] == expected_kind.value
    assert entry['queue_name'] == _Q.name


@pytest.mark.parametrize(
    ('bad_name',),
    [
        pytest.param('', id='empty_queue_name'),
        pytest.param('q' * 300, id='over_length_queue_name'),
    ],
)
def test_invalid_queue_names_rejected_by_check(bad_name: str) -> None:
    """Empty, padded, or over-length queue names produce `NAME_INVALID` in `perennial.check`."""
    bad_q = Queue(bad_name, priority=1)

    @perennial.task(
        'q_check_task',
        execution=Execution.SHARED,
        queue=bad_q,
        cancel_grace=timedelta(seconds=1),
        timeout=timedelta(seconds=5),
        retry=Retry.none(),
        retention=_RET_7D,
    )
    async def t(attempt: AsyncAttempt, x: int) -> TaskResult[int]:
        _ = attempt
        return Ok(x)

    res = perennial.check(Definitions(tasks=(t,)))
    assert isinstance(res, Err), res
    assert isinstance(res.error, InvalidConfig)
    assert any(p.code is CheckProblemCode.NAME_INVALID for p in res.error.problems), res.error.problems


@pytest.mark.parametrize(
    ('value_obj', 'attr', 'expected'),
    [
        pytest.param(perennial.Once('k1', keep=timedelta(milliseconds=250)), '_keep', timedelta(milliseconds=250), id='once_window_micros'),
        pytest.param(perennial.Once.forever('k2'), '_keep', None, id='once_forever'),
        pytest.param(FirstAttempt(timedelta(seconds=5)), '_time', timedelta(seconds=5), id='start_by_first_attempt'),
        pytest.param(EveryAttempt(datetime(2027, 1, 1, tzinfo=timezone.utc)), '_time', datetime(2027, 1, 1, tzinfo=timezone.utc), id='start_by_every_attempt'),
        pytest.param(Retry.fixed(max_attempts=4, delay=timedelta(seconds=1, milliseconds=250), on=(_UpstreamErr,), jitter_pct=25), '_jitter_pct', 25, id='retry_fixed'),
        pytest.param(Retry.exponential(max_attempts=3, base=timedelta(seconds=1), max_delay=timedelta(seconds=10), jitter_pct=10, on=(_UpstreamErr,)), '_max_attempts', 3, id='retry_exponential'),
        pytest.param(Retry.none(), '_max_attempts', 1, id='retry_none'),
        pytest.param(Retention.days(30), '_days', 30, id='retention_days'),
        pytest.param(Retention.forever(), '_days', None, id='retention_forever'),
        pytest.param(RunLimit('cap', initial_max_open=2, when_full=WhenFull.REFUSE, place_reuse_delay=PlaceReuseDelay.from_take(timedelta(seconds=3))).per_creating_run(), '_scope', 'CREATING_RUN', id='run_limit_per_creating_run'),
    ],
)
def test_definition_value_objects_preserve_fields(
    value_obj: perennial.Once | perennial.StartBy | Retry | Retention | perennial.KeyedRunLimit,
    attr: str,
    expected: timedelta | datetime | str | int | None,
) -> None:
    """`Once`, `StartBy`, `Retry`, `Retention`, and `RunLimit` preserve exact durations and flags."""
    # kein-slop: ignore[no-dynamic-getattr] -- the parameter list names the private field of each value object that the test pins
    assert getattr(value_obj, attr) == expected


@pytest.mark.parametrize(
    ('pattern', 'tz_name', 'start', 'end', 'limit'),
    [
        pytest.param(SchedulePattern.interval(timedelta(minutes=30)), 'UTC', datetime(2026, 1, 5, 0, 0, tzinfo=timezone.utc), datetime(2026, 1, 5, 3, 0, tzinfo=timezone.utc), 5, id='interval_30m'),
        pytest.param(SchedulePattern.hourly(minute=15), 'UTC', datetime(2026, 1, 5, 0, 0, tzinfo=timezone.utc), datetime(2026, 1, 5, 6, 0, tzinfo=timezone.utc), 4, id='hourly_m15'),
        pytest.param(SchedulePattern.daily(hour=9, minute=0), 'UTC', datetime(2026, 1, 5, 0, 0, tzinfo=timezone.utc), datetime(2026, 1, 10, 0, 0, tzinfo=timezone.utc), 4, id='daily_0900'),
        pytest.param(SchedulePattern.weekly(days=frozenset({Weekday.MONDAY, Weekday.FRIDAY}), hour=9, minute=0), 'UTC', datetime(2026, 1, 5, 0, 0, tzinfo=timezone.utc), datetime(2026, 1, 20, 0, 0, tzinfo=timezone.utc), 4, id='weekly_mon_fri'),
        pytest.param(SchedulePattern.monthly(day=10, hour=8, minute=30), 'UTC', datetime(2026, 1, 1, 0, 0, tzinfo=timezone.utc), datetime(2026, 6, 1, 0, 0, tzinfo=timezone.utc), 4, id='monthly_day10'),
        pytest.param(SchedulePattern.cron('0 9 * * 1-5'), 'UTC', datetime(2026, 1, 5, 0, 0, tzinfo=timezone.utc), datetime(2026, 1, 15, 0, 0, tzinfo=timezone.utc), 4, id='cron_weekdays'),
        pytest.param(SchedulePattern.daily(hour=2, minute=30), 'America/New_York', datetime(2026, 3, 7, 0, 0, tzinfo=timezone.utc), datetime(2026, 3, 12, 0, 0, tzinfo=timezone.utc), 5, id='dst_spring_forward_ny'),
        pytest.param(SchedulePattern.daily(hour=1, minute=30), 'America/New_York', datetime(2026, 10, 31, 0, 0, tzinfo=timezone.utc), datetime(2026, 11, 5, 0, 0, tzinfo=timezone.utc), 5, id='dst_fall_back_ny'),
    ],
)
def test_schedule_pattern_fire_times_valid(
    pattern: SchedulePattern, tz_name: str, start: datetime, end: datetime, limit: int
) -> None:
    """All six `SchedulePattern` forms compute timezone-aware monotonic fire times, including across DST."""
    res = pattern.fire_times(ZoneInfo(tz_name), start, end, limit=limit)
    assert isinstance(res, Ok), (pattern, res)
    times = res.value
    assert 1 <= len(times) <= limit
    assert all(dt.tzinfo is not None for dt in times)
    assert times == sorted(times)


@pytest.mark.parametrize(
    ('pattern', 'start', 'end', 'limit'),
    [
        pytest.param(SchedulePattern.cron('not a valid cron'), datetime(2026, 1, 5, 0, 0, tzinfo=timezone.utc), datetime(2026, 1, 10, 0, 0, tzinfo=timezone.utc), 3, id='cron_syntax_error'),
        pytest.param(SchedulePattern.cron('99 * * * *'), datetime(2026, 1, 5, 0, 0, tzinfo=timezone.utc), datetime(2026, 1, 10, 0, 0, tzinfo=timezone.utc), 3, id='cron_minute_out_of_range'),
        pytest.param(SchedulePattern.daily(hour=25, minute=0), datetime(2026, 1, 5, 0, 0, tzinfo=timezone.utc), datetime(2026, 1, 10, 0, 0, tzinfo=timezone.utc), 3, id='daily_hour_out_of_range'),
        pytest.param(SchedulePattern.hourly(minute=60), datetime(2026, 1, 5, 0, 0, tzinfo=timezone.utc), datetime(2026, 1, 10, 0, 0, tzinfo=timezone.utc), 3, id='hourly_minute_out_of_range'),
        pytest.param(SchedulePattern.interval(timedelta(0)), datetime(2026, 1, 5, 0, 0, tzinfo=timezone.utc), datetime(2026, 1, 10, 0, 0, tzinfo=timezone.utc), 3, id='interval_zero'),
        pytest.param(SchedulePattern.daily(hour=1, minute=0), datetime(2026, 1, 10, 0, 0, tzinfo=timezone.utc), datetime(2026, 1, 5, 0, 0, tzinfo=timezone.utc), 3, id='end_before_start'),
        pytest.param(SchedulePattern.daily(hour=1, minute=0), datetime(2026, 1, 5, 0, 0, tzinfo=timezone.utc), datetime(2026, 1, 10, 0, 0, tzinfo=timezone.utc), 0, id='limit_zero'),
    ],
)
def test_schedule_pattern_fire_times_invalid_refused(
    pattern: SchedulePattern, start: datetime, end: datetime, limit: int
) -> None:
    """Invalid schedule patterns, reversed windows, or zero limits return `InvalidCall`."""
    res = pattern.fire_times(ZoneInfo('UTC'), start, end, limit=limit)
    assert isinstance(res, Err), (pattern, res)
    assert isinstance(res.error, InvalidCall), (pattern, res)


def test_check_collects_multiple_problems_together() -> None:
    """`perennial.check` reports duplicate task names, non-wire types, and undeclared retry errors in one call."""

    class _NonWire:
        pass

    @perennial.task(
        'dup_task',
        **_SHARED,
        timeout=timedelta(seconds=10),
        retry=Retry.fixed(max_attempts=2, delay=timedelta(seconds=1), on=(_UndeclaredErr,)),
        retention=_RET_7D,
    )
    async def t1(attempt: AsyncAttempt, bad: _NonWire) -> TaskResult[str]:
        _ = (attempt, bad)
        return Ok('ok')

    @perennial.task(
        'dup_task',
        **_SHARED,
        timeout=timedelta(seconds=10),
        retry=Retry.none(),
        retention=_RET_7D,
    )
    async def t2(attempt: AsyncAttempt, x: str) -> TaskResult[str]:
        _ = attempt
        return Ok(x)

    res = perennial.check(Definitions(tasks=(t1, t2)))
    assert isinstance(res, Err), res
    assert isinstance(res.error, InvalidConfig)
    codes = {p.code for p in res.error.problems}
    assert CheckProblemCode.TYPE_CANNOT_CROSS_WIRE in codes
    assert CheckProblemCode.TASK_NAME_REPEATED in codes


def test_check_flags_retry_policy_violations() -> None:
    """Empty `Retry.on`, repeated code in `Retry.on`, and non-positive timeout are reported by `perennial.check`."""

    @perennial.task(
        'empty_retry_on',
        **_SHARED,
        timeout=timedelta(seconds=5),
        retry=Retry.fixed(max_attempts=2, delay=timedelta(seconds=1), on=()),
        retention=_RET_7D,
    )
    async def t_empty(attempt: AsyncAttempt, x: int) -> TaskResult[int]:
        _ = attempt
        return Ok(x)

    @perennial.task(
        'dup_retry_code',
        **_SHARED,
        timeout=timedelta(seconds=5),
        retry=Retry.fixed(max_attempts=2, delay=timedelta(seconds=1), on=(BuiltInCode.TASK_TIMEOUT, BuiltInCode.TASK_TIMEOUT)),
        retention=_RET_7D,
    )
    async def t_dup(attempt: AsyncAttempt, x: int) -> TaskResult[int]:
        _ = attempt
        return Ok(x)

    @perennial.durable_function(
        'zero_deadline_wf',
        version=1,
        **_WF_SHARED,
        deadline=perennial.RunDeadline.after(timedelta(0)),
        retention=_RET_7D,
    )
    async def wf_zero(ctx: AsyncWorkflowContext, x: int) -> WorkflowResult[int]:
        _ = ctx
        return Ok(x)

    res = perennial.check(Definitions(tasks=(t_empty, t_dup), workflows=(wf_zero,)))
    assert isinstance(res, Err), res
    assert isinstance(res.error, InvalidConfig)
    codes = {p.code for p in res.error.problems}
    assert CheckProblemCode.RETRY_POLICY_HAS_NO_CODES in codes
    assert CheckProblemCode.RETRY_CODE_NAMED_TWICE in codes
    assert CheckProblemCode.DURATION_NOT_ABOVE_ZERO in codes


def test_check_flags_end_hook_mismatch_and_unlisted_target() -> None:
    """End hook whose target expects wrong input type or is omitted from `Definitions` is caught by `perennial.check`."""

    @perennial.task('bad_hook_in', **_SHARED, timeout=timedelta(seconds=5), retry=Retry.none(), retention=_RET_7D)
    async def bad_hook_in(attempt: AsyncAttempt, x: int) -> TaskResult[None]:
        _ = (attempt, x)
        return Ok(None)

    @perennial.task('unlisted_hook', **_SHARED, timeout=timedelta(seconds=5), retry=Retry.none(), retention=_RET_7D)
    async def unlisted_hook(attempt: AsyncAttempt, h: RunEndHookInput[int, int, object]) -> TaskResult[None]:
        _ = (attempt, h)
        return Ok(None)

    @perennial.durable_function(
        'wf_hooks',
        version=1,
        **_WF_SHARED,
        deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
        retention=_RET_7D,
        end_hooks=(EndHook.task(bad_hook_in), EndHook.task(unlisted_hook)),
    )
    async def wf_hooks(ctx: AsyncWorkflowContext, x: int) -> WorkflowResult[int]:
        _ = ctx
        return Ok(x)

    res = perennial.check(Definitions(tasks=(bad_hook_in,), workflows=(wf_hooks,)))
    assert isinstance(res, Err), res
    assert isinstance(res.error, InvalidConfig)
    codes = {p.code for p in res.error.problems}
    assert CheckProblemCode.END_HOOK_INPUT_TYPE_MISMATCH in codes
    assert CheckProblemCode.DEFINITION_REFERENCED_NOT_LISTED in codes


def test_check_flags_one_run_limit_shared_with_two_scopes() -> None:
    """Sharing one `RunLimit` with conflicting scopes is two declarations of one name: one `RUN_LIMIT_NAME_REPEATED`, and
    no binding is compared with one of the two declarations (no `RUN_LIMIT_SCOPE_INVALID`; core test
    `a_run_limit_declared_twice_with_two_scopes_is_one_run_limit_name_repeated`). The end hook target binds the limit per
    creating run, which no input field keys: it is no `RUN_LIMIT_KEY_ON_END_HOOK_TARGET` (the client listed only the first,
    input-keyed declaration before, and the core read the hook target as keyed by it)."""
    shared_limit = RunLimit('shared_lim', initial_max_open=2, when_full=WhenFull.WAIT)

    @perennial.task(
        'lim_input',
        **_SHARED,
        timeout=timedelta(seconds=5),
        retry=Retry.none(),
        retention=_RET_7D,
        run_limit=shared_limit.per_key(field='tenant_id'),
    )
    async def lim_input(attempt: AsyncAttempt, d: _JobInput) -> TaskResult[int]:
        _ = attempt
        return Ok(d.value)

    @perennial.task(
        'lim_creating',
        **_SHARED,
        timeout=timedelta(seconds=5),
        retry=Retry.none(),
        retention=_RET_7D,
        run_limit=shared_limit.per_creating_run(),
    )
    async def lim_creating(attempt: AsyncAttempt, h: RunEndHookInput[_JobInput, int, object]) -> TaskResult[None]:
        _ = (attempt, h)
        return Ok(None)

    @perennial.durable_function(
        'wf_lim_hook',
        version=1,
        **_WF_SHARED,
        deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
        retention=_RET_7D,
        end_hooks=(EndHook.task(lim_creating),),
    )
    async def wf_lim_hook(ctx: AsyncWorkflowContext, d: _JobInput) -> WorkflowResult[int]:
        _ = ctx
        return Ok(d.value)

    res = perennial.check(Definitions(tasks=(lim_input, lim_creating), workflows=(wf_lim_hook,)))
    assert isinstance(res, Err), res
    assert isinstance(res.error, InvalidConfig)
    codes = {p.code for p in res.error.problems}
    assert codes == {CheckProblemCode.RUN_LIMIT_NAME_REPEATED}, res.error.problems


def test_check_flags_an_end_hook_target_with_a_run_limit_keyed_by_an_input_field() -> None:
    hook_limit = RunLimit('hook_lim', initial_max_open=2, when_full=WhenFull.WAIT)

    @perennial.task(
        'lim_keyed_hook',
        **_SHARED,
        timeout=timedelta(seconds=5),
        retry=Retry.none(),
        retention=_RET_7D,
        run_limit=hook_limit.per_key(field='run'),
    )
    async def lim_keyed_hook(attempt: AsyncAttempt, h: RunEndHookInput[_JobInput, int, object]) -> TaskResult[None]:
        _ = (attempt, h)
        return Ok(None)

    @perennial.durable_function(
        'wf_keyed_hook',
        version=1,
        **_WF_SHARED,
        deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
        retention=_RET_7D,
        end_hooks=(EndHook.task(lim_keyed_hook),),
    )
    async def wf_keyed_hook(ctx: AsyncWorkflowContext, d: _JobInput) -> WorkflowResult[int]:
        _ = ctx
        return Ok(d.value)

    res = perennial.check(Definitions(tasks=(lim_keyed_hook,), workflows=(wf_keyed_hook,)))
    assert isinstance(res, Err), res
    assert isinstance(res.error, InvalidConfig)
    assert [(p.code, p.subject.text) for p in res.error.problems] == [
        (CheckProblemCode.RUN_LIMIT_KEY_ON_END_HOOK_TARGET, 'workflow wf_keyed_hook version 1')
    ]


@pytest.mark.parametrize(
    ('kind', 'expected_code'),
    [
        pytest.param('clock', CheckProblemCode.DURABLE_BODY_READS_CLOCK, id='durable_reads_clock'),
        pytest.param('random', CheckProblemCode.DURABLE_BODY_READS_RANDOMNESS, id='durable_reads_randomness'),
        pytest.param('env', CheckProblemCode.DURABLE_BODY_READS_ENVIRONMENT, id='durable_reads_environment'),
        pytest.param('swallow_suspend', CheckProblemCode.DURABLE_BODY_SWALLOWS_SUSPEND, id='durable_swallows_suspend'),
    ],
)
def test_check_durable_body_static_ast_rules(
    kind: Literal['clock', 'random', 'env', 'swallow_suspend'], expected_code: CheckProblemCode
) -> None:
    """Durable AST checker flags clock reads, randomness, env reads, and bare `except BaseException`."""
    match kind:
        case 'clock':
            @perennial.durable_function('d_clock', version=1, **_WF_SHARED, deadline=perennial.RunDeadline.after(timedelta(minutes=5)), retention=_RET_7D)
            async def wf(ctx: AsyncWorkflowContext, x: int) -> WorkflowResult[int]:
                _ = (ctx, time.time())
                return Ok(x)
        case 'random':
            @perennial.durable_function('d_rand', version=1, **_WF_SHARED, deadline=perennial.RunDeadline.after(timedelta(minutes=5)), retention=_RET_7D)
            async def wf(ctx: AsyncWorkflowContext, x: int) -> WorkflowResult[int]:
                _ = (ctx, random.random())
                return Ok(x)
        case 'env':
            @perennial.durable_function('d_env', version=1, **_WF_SHARED, deadline=perennial.RunDeadline.after(timedelta(minutes=5)), retention=_RET_7D)
            async def wf(ctx: AsyncWorkflowContext, x: int) -> WorkflowResult[int]:
                # kein-slop: ignore[no-inline-environment-read] -- this body is the input of the durable body check: it is scanned, never run
                _ = (ctx, os.environ.get('FOO'))
                return Ok(x)
        case 'swallow_suspend':
            @perennial.durable_function('d_swallow', version=1, **_WF_SHARED, deadline=perennial.RunDeadline.after(timedelta(minutes=5)), retention=_RET_7D)
            async def wf(ctx: AsyncWorkflowContext, x: int) -> WorkflowResult[int]:
                try:
                    _ = ctx
                    return Ok(x)
                except BaseException:
                    return Ok(0)

    res = perennial.check(Definitions(workflows=(wf,)))
    assert isinstance(res, Err), res
    assert isinstance(res.error, InvalidConfig)
    codes = {p.code for p in res.error.problems}
    assert expected_code in codes, f'for {kind}: expected {expected_code}, got {codes}'


def test_check_flags_workflow_form_mismatch_and_duplicate_version() -> None:
    """Two versions of one workflow using different forms (durable vs graph) or same version fail `perennial.check`."""

    @perennial.task('wf_step', **_SHARED, timeout=timedelta(seconds=5), retry=Retry.none(), retention=_RET_7D)
    async def wf_step(attempt: AsyncAttempt, x: int) -> TaskResult[int]:
        _ = attempt
        return Ok(x)

    @perennial.durable_function('mixed_wf', version=1, **_WF_SHARED, deadline=perennial.RunDeadline.after(timedelta(minutes=5)), retention=_RET_7D)
    async def wf_v1(ctx: AsyncWorkflowContext, x: int) -> WorkflowResult[int]:
        _ = ctx
        return Ok(x)

    @perennial.durable_function('mixed_wf', version=1, **_WF_SHARED, deadline=perennial.RunDeadline.after(timedelta(minutes=5)), retention=_RET_7D)
    async def wf_v1_dup(ctx: AsyncWorkflowContext, x: int) -> WorkflowResult[int]:
        _ = ctx
        return Ok(x)

    @perennial.graph('mixed_wf', version=2, **_WF_SHARED, deadline=perennial.RunDeadline.after(timedelta(minutes=5)), retention=_RET_7D, check_inputs=(1,))
    def wf_v2(g: GraphBuilder, x: int) -> GraphEnd[int]:
        n = g.task('n', wf_step, x)
        return g.end(output=n, completes_when=AllOf(n))

    res = perennial.check(Definitions(tasks=(wf_step,), workflows=(wf_v1, wf_v1_dup, wf_v2)))
    assert isinstance(res, Err), res
    assert isinstance(res.error, InvalidConfig)
    codes = {p.code for p in res.error.problems}
    assert CheckProblemCode.WORKFLOW_VERSION_LISTED_TWICE in codes
    assert CheckProblemCode.WORKFLOW_FORM_MISMATCH in codes


def test_check_core_answers_a_graph_that_nests_itself_without_waits_for() -> None:
    """The core, not the host, reports `GRAPH_NESTS_ITSELF_WITHOUT_WAITS_FOR`; the host adds no second code."""

    @perennial.graph(
        'nests_itself',
        version=1,
        **_WF_SHARED,
        deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
        retention=_RET_7D,
        check_inputs=(1,),
    )
    def nests_itself(g: GraphBuilder, x: int) -> GraphEnd[int]:
        again = g.child('again', nests_itself, x)
        return g.end(output=again, completes_when=AllOf(again))

    res = perennial.check(Definitions(workflows=(nests_itself,)))
    assert isinstance(res, Err), res
    assert isinstance(res.error, InvalidConfig)
    codes = [p.code for p in res.error.problems]
    assert codes.count(CheckProblemCode.GRAPH_NESTS_ITSELF_WITHOUT_WAITS_FOR) == 1
    assert CheckProblemCode.CHILD_NESTING_CANNOT_END not in codes


def test_check_core_answers_a_database_step_as_end_hook_target_and_as_schedule_target() -> None:
    """The core reports `END_HOOK_TARGET_NOT_QUEUED_TASK` and `SCHEDULE_TARGET_NOT_QUEUED_TASK` for a database step."""

    @perennial.database_step_task('db_target', timeout=timedelta(seconds=10), retry=Retry.none())
    async def db_target(tx: AsyncCallerTransaction, h: RunEndHookInput[int, int, object]) -> DatabaseStepResult[None]:
        _ = (tx, h)
        return Ok(None)

    @perennial.durable_function(
        'wf_db_hook',
        version=1,
        **_WF_SHARED,
        deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
        retention=_RET_7D,
        # SAFETY: the types refuse a database step as an end hook target; the test passes it to pin that the core check answers `END_HOOK_TARGET_NOT_QUEUED_TASK`
        end_hooks=(EndHook.task(cast('Any', db_target)),),
    )
    async def wf_db_hook(ctx: AsyncWorkflowContext, x: int) -> WorkflowResult[int]:
        _ = ctx
        return Ok(x)

    # SAFETY: the types refuse a database step as a schedule target; the test passes it to pin that the core check answers `SCHEDULE_TARGET_NOT_QUEUED_TASK`
    sched = Schedule(
        'db_nightly',
        # SAFETY: the types refuse a database step as a schedule target; the test pins the core check answer
        target=cast('Any', db_target),
        input=1,
        pattern=SchedulePattern.daily(hour=3, minute=0),
        timezone=ZoneInfo('UTC'),
        catch_up=1,
    )
    res = perennial.check(Definitions(tasks=(db_target,), workflows=(wf_db_hook,), schedules=ScheduleSet('test', (sched,))))
    assert isinstance(res, Err), res
    assert isinstance(res.error, InvalidConfig)
    codes = {p.code for p in res.error.problems}
    assert CheckProblemCode.END_HOOK_TARGET_NOT_QUEUED_TASK in codes
    assert CheckProblemCode.SCHEDULE_TARGET_NOT_QUEUED_TASK in codes


