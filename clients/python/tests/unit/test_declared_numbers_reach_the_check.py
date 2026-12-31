# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportUnknownLambdaType=false
"""The numbers of the definitions reach the check of the core as they are declared.

- A Python `int` of any width in a declaration field is one `VALUE_OUT_OF_BOUND` of that field at `check` and at
  `create`, with the number as written; the bridge raised `OverflowError` for a number outside the width of its field.
  A duration at or below zero (retention days) is one `DURATION_NOT_ABOVE_ZERO` instead (spec: one code per cause).
- A task option outside its bound (a retry wait below 1 s, a jitter above 100, a cap of the longest wait of 0) is
  refused at `check` and at `create`; the bridge built empty stored options of it and `create` accepted it.
- A workflow version that the code registry cannot hold is one problem of the version, not a raise of the bridge.

Expected texts: the field names and the form "`<field>` is <number>; the bound is <least>..=<most>" are the ones of the
check of the core (`core/src/check/rules/parse.rs`, `parse_task.rs`); each bound is the one of the spec
(`spec/model/definitions.toml`) and of the core constant that it names.
"""

from __future__ import annotations

import sys
from collections.abc import Callable
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final, Never
from zoneinfo import ZoneInfo

import pytest

import perennial
from perennial._catalog.defaults import WORKFLOW_MAX_STEPS_PER_SEGMENT
from tests.flow_support import Num, ok_task

URL: Final = 'postgresql://u@h/d'
SECOND: Final = timedelta(seconds=1)
WEEK: Final = perennial.Retention.days(7)
NO_RETRY: Final = perennial.Retry.none()
OUT_OF_BOUND: Final = perennial.CheckProblemCode.VALUE_OUT_OF_BOUND
NOT_ABOVE_ZERO: Final = perennial.CheckProblemCode.DURATION_NOT_ABOVE_ZERO

WIDE_NUMBERS: Final = [
    pytest.param(2**63, id='2**63'),
    pytest.param(2**70, id='2**70'),
    pytest.param(-(2**70), id='-2**70'),
]
"""Numbers outside the signed 64-bit range: the least positive one, one far above it, and one far below 0."""

ATTEMPTS_BOUND: Final = '2..=32767'
"""`Retry.max_attempts` (spec: 2..32,767; core `RETRY_POLICY_ATTEMPTS_MINIMUM..=RETRY_POLICY_ATTEMPTS_MAXIMUM`)."""
SIGNAL_BUFFER_BOUND: Final = '1..=10000'
"""`signal(buffer_limit)` (spec: 1..10,000; core `MAX_SIGNAL_BUFFER_LIMIT`)."""
RUN_LIMIT_BOUND: Final = '1..=10000'
"""`RunLimit.initial_max_open` (spec: 1..10,000; core `RUN_LIMIT_MAXIMUM`)."""
VERSION_BOUND: Final = '1..=32767'
"""A workflow version (core `MIN_WORKFLOW_VERSION..=MAX_WORKFLOW_VERSION`)."""
CATCH_UP_BOUND: Final = '1..=2147483647'
"""`Schedule.catch_up` (spec: 1..2,147,483,647)."""
RETENTION_BOUND: Final = '1..=18250'
"""`Retention.days` (1 to 18,250 days; core `RETENTION_PERIOD_MAXIMUM`)."""
CAP_BOUND: Final = '1..=2147483647'
"""`Cap.at_most` of a queue and of the cluster (spec: 1..2,147,483,647)."""
TIMEOUT_BOUND: Final = '1000000..=4294967295000'
"""A task timeout in microseconds (spec: 1 s..49.7 days; core `MIN_TASK_TIMEOUT_MICROS..=MAX_TASK_TIMEOUT_MICROS`)."""
RETRY_WAIT_BOUND: Final = '1000000..=9223372036854775807'
"""One wait of a retry policy in microseconds (core `MIN_RETRY_INTERVAL_MICROS..=MAX_RETRY_DURATION_MICROS`)."""
MAX_DELAY_BOUND: Final = '1..=9223372036854775807'
"""The longest wait of an exponential policy in microseconds (above 0; core `MAX_RETRY_DURATION_MICROS`)."""
JITTER_BOUND: Final = '0..=100'
"""`jitter_pct` (spec: 0..100; core `MAX_JITTER_PERCENT`)."""
STORED_VALUE_BOUND: Final = '1024..=267386880'
"""`Cluster.stored_value_limit` (spec: 1 KiB..255 MiB)."""
BATCHES_BOUND: Final = '0..=10000'
"""`Cluster.batches_at_once` (spec: 0..10,000)."""
LOCK_ENTRIES_BOUND: Final = '0..=4294967295'
"""`Cluster.lock_entries_for_other_apps` (core: the `u32` that the server checks read)."""

LONGEST_TIMEDELTA_MICROS: Final = 86_399_999_913_600_000_000
"""The microseconds of `timedelta(days=999_999_999)`, the longest days that a `timedelta` holds: above 2**63."""


@dataclass(frozen=True)
class Refusal:
    """One refused declaration: the definitions, and the subject, the detail and the code of its one problem."""

    definitions: perennial.Definitions
    subject: str
    detail: str
    code: perennial.CheckProblemCode = OUT_OF_BOUND


def _detail(field: str, number: int, bound: str) -> str:
    return f'`{field}` is {number}; the bound is {bound}'


def _not_above_zero_detail(field: str, number: int) -> str:
    return f'`{field}` is {number}; a duration is above zero'


def _task(
    name: str,
    *,
    timeout: timedelta = 10 * SECOND,
    retention: perennial.Retention = WEEK,
    queue: perennial.Queue = perennial.Queue.DEFAULT,
    retry: perennial.Retry = NO_RETRY,
    run_limit: perennial.RunLimit | None = None,
) -> perennial.Task[Num, int, Never]:
    @perennial.task(
        name,
        execution=perennial.Execution.SHARED,
        timeout=timeout,
        cancel_grace=SECOND,
        retry=retry,
        retention=retention,
        queue=queue,
        run_limit=run_limit,
    )
    async def body(attempt: perennial.AsyncAttempt, value: Num) -> perennial.TaskResult[int]:
        _ = attempt
        return perennial.Ok(value.n)

    return body


def _durable(
    name: str,
    *,
    version: int = 1,
    signals: tuple[type[perennial.AnySignal], ...] = (),
    max_steps_per_segment: int = WORKFLOW_MAX_STEPS_PER_SEGMENT,
) -> perennial.DurableFunction[Num, int, Never]:
    @perennial.durable_function(
        name,
        version=version,
        execution=perennial.Execution.SHARED,
        deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
        retention=WEEK,
        signals=signals,
        max_steps_per_segment=max_steps_per_segment,
    )
    async def body(ctx: perennial.AsyncWorkflowContext, value: Num) -> perennial.WorkflowResult[int]:
        _ = ctx
        return perennial.Ok(value.n)

    return body


def _graph(name: str, *, version: int) -> perennial.Graph[Num, int]:
    def build(g: perennial.GraphBuilder, value: Num) -> perennial.GraphEnd[int]:
        node = g.task('n', ok_task, value)
        return g.end(output=node, completes_when=perennial.AllOf(node))

    return perennial.graph(
        name,
        version=version,
        execution=perennial.Execution.SHARED,
        deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
        retention=WEEK,
        check_inputs=(Num(1),),
    )(build)


def _retry_attempts(number: int) -> Refusal:
    retry = perennial.Retry.fixed(max_attempts=number, delay=SECOND, on=(perennial.BuiltInCode.TASK_TIMEOUT,))
    task = _task('decl_attempts', retry=retry)
    return Refusal(perennial.Definitions(tasks=(task,)), 'task decl_attempts', _detail('max_attempts', number, ATTEMPTS_BOUND))


def _signal_buffer(number: int) -> Refusal:
    @perennial.signal('decl.sig', buffer_limit=number)
    @dataclass(frozen=True)
    class Sig(perennial.Signal):
        note: str

    durable = _durable('decl_signals', signals=(Sig,))
    detail = _detail('signal decl.sig buffer_limit', number, SIGNAL_BUFFER_BOUND)
    return Refusal(perennial.Definitions(tasks=(ok_task,), workflows=(durable,)), 'workflow decl_signals', detail)


def _run_limit(number: int) -> Refusal:
    limit = perennial.RunLimit('decl_limit', initial_max_open=number, when_full=perennial.WhenFull.WAIT)
    task = _task('decl_limited', run_limit=limit)
    detail = _detail('initial_max_open', number, RUN_LIMIT_BOUND)
    return Refusal(perennial.Definitions(tasks=(task,)), 'run limit decl_limit', detail)


def _durable_version(number: int) -> Refusal:
    durable = _durable('decl_version', version=number)
    subject = f'workflow decl_version version {number}'
    return Refusal(perennial.Definitions(tasks=(ok_task,), workflows=(durable,)), subject, _detail('version', number, VERSION_BOUND))


def _graph_version(number: int) -> Refusal:
    graph = _graph('decl_graph_version', version=number)
    subject = f'workflow decl_graph_version version {number}'
    return Refusal(perennial.Definitions(tasks=(ok_task,), workflows=(graph,)), subject, _detail('version', number, VERSION_BOUND))


def _schedule_catch_up(number: int) -> Refusal:
    schedule = perennial.Schedule(
        'decl_schedule',
        target=ok_task,
        input=Num(1),
        pattern=perennial.SchedulePattern.daily(hour=3, minute=0),
        timezone=ZoneInfo('UTC'),
        catch_up=number,
    )
    detail = _detail('catch_up', number, CATCH_UP_BOUND)
    return Refusal(perennial.Definitions(tasks=(ok_task,), schedules=perennial.ScheduleSet('test', (schedule,))), 'schedule decl_schedule', detail)


def _retention_days(number: int) -> Refusal:
    """Retention days are a duration: at or below zero it is `DURATION_NOT_ABOVE_ZERO`, above its bound
    `VALUE_OUT_OF_BOUND` (spec: `catalog.toml`, one code per cause)."""
    definitions = perennial.Definitions(tasks=(_task('decl_retention', retention=perennial.Retention.days(number)),))
    if number <= 0:
        return Refusal(definitions, 'retention classes', _not_above_zero_detail('retention days', number), NOT_ABOVE_ZERO)
    return Refusal(definitions, 'retention classes', _detail('retention days', number, RETENTION_BOUND))


def _queue_cap(number: int) -> Refusal:
    task = _task('decl_capped', queue=perennial.Queue('decl_q', priority=5, cap=perennial.Cap.at_most(number)))
    return Refusal(perennial.Definitions(tasks=(task,)), 'queue decl_q', _detail('cap', number, CAP_BOUND))


WIDE_DECLARATIONS: Final[list[Any]] = [
    pytest.param(_retry_attempts, id='retry-max_attempts'),
    pytest.param(_signal_buffer, id='signal-buffer_limit'),
    pytest.param(_run_limit, id='run-limit-initial_max_open'),
    pytest.param(_durable_version, id='durable-function-version'),
    pytest.param(_graph_version, id='graph-version'),
    pytest.param(_schedule_catch_up, id='schedule-catch_up'),
    pytest.param(_retention_days, id='retention-days'),
    pytest.param(_queue_cap, id='queue-cap'),
]


def _only_problem(answer: perennial.Ok[object] | perennial.Err[perennial.InvalidConfig]) -> tuple[perennial.CheckProblemCode, str, str]:
    assert isinstance(answer, perennial.Err) and isinstance(answer.error, perennial.InvalidConfig), answer
    problems = [(problem.code, problem.subject.text, problem.detail) for problem in answer.error.problems]
    assert len(problems) == 1, problems
    return problems[0]


def _refused_once_at_check_and_create(refusal: Refusal) -> None:
    expected = (refusal.code, refusal.subject, refusal.detail)
    assert _only_problem(perennial.check(refusal.definitions)) == expected
    created = perennial.AsyncPerennial.create(refusal.definitions, database=perennial.Database(url=URL))
    assert _only_problem(created) == expected


@pytest.mark.parametrize('number', WIDE_NUMBERS)
@pytest.mark.parametrize('declare', WIDE_DECLARATIONS)
def test_a_declaration_number_outside_64_bits_is_one_value_out_of_bound_of_its_field_at_check_and_at_create(
    declare: Callable[[int], Refusal], number: int
) -> None:
    _refused_once_at_check_and_create(declare(number))


def test_a_number_of_more_digits_than_python_writes_is_named_by_its_bits_and_refused_once_not_raised() -> None:
    """Python refuses to write an `int` of more than `sys.get_int_max_str_digits()` digits (4,300 by default) as text;
    the number is still one `VALUE_OUT_OF_BOUND`, named by its size."""
    digits_limit = sys.get_int_max_str_digits()
    assert digits_limit > 0, 'the interpreter writes ints of any size: the case needs its digit limit'
    for number, name in ((10**digits_limit, 'an int'), (-(10**digits_limit), 'a negative int')):
        retry = perennial.Retry.fixed(max_attempts=number, delay=SECOND, on=(perennial.BuiltInCode.TASK_TIMEOUT,))
        task = _task('decl_attempts', retry=retry)
        detail = f'`max_attempts` is {name} of {number.bit_length()} bits; the bound is {ATTEMPTS_BOUND}'
        _refused_once_at_check_and_create(Refusal(perennial.Definitions(tasks=(task,)), 'task decl_attempts', detail))


def test_a_task_timeout_longer_than_64_bits_of_microseconds_is_one_value_out_of_bound_at_check_and_at_create() -> None:
    task = _task('decl_timeout', timeout=timedelta(days=999_999_999))
    detail = _detail('timeout_micros', LONGEST_TIMEDELTA_MICROS, TIMEOUT_BOUND)
    _refused_once_at_check_and_create(Refusal(perennial.Definitions(tasks=(task,)), 'task decl_timeout', detail))


@pytest.mark.parametrize('number', [pytest.param(0, id='0'), pytest.param(32_768, id='32768')])
@pytest.mark.parametrize('declare', [_durable_version, _graph_version])
def test_a_workflow_version_that_the_code_registry_cannot_hold_is_one_problem_of_the_version_not_a_raise(
    declare: Callable[[int], Refusal], number: int
) -> None:
    _refused_once_at_check_and_create(declare(number))


SEGMENT_STEPS_BOUND: Final = '1..=10000'
"""`max_steps_per_segment` of a durable function (decorator: 1 to 10,000; core `MAX_STEPS_PER_SEGMENT_MAXIMUM`)."""

SEGMENT_STEPS_REFUSED: Final = [
    pytest.param(0, id='0'),
    pytest.param(10_001, id='10001'),
    pytest.param(2**70, id='2**70'),
]


def _segment_steps(number: int) -> Refusal:
    durable = _durable('decl_segments', max_steps_per_segment=number)
    detail = _detail('max_steps_per_segment', number, SEGMENT_STEPS_BOUND)
    return Refusal(perennial.Definitions(tasks=(ok_task,), workflows=(durable,)), 'workflow decl_segments version 1', detail)


def _problems(answer: perennial.Ok[object] | perennial.Err[perennial.InvalidConfig]) -> list[tuple[perennial.CheckProblemCode, str, str]]:
    assert isinstance(answer, perennial.Err) and isinstance(answer.error, perennial.InvalidConfig), answer
    return [(problem.code, problem.subject.text, problem.detail) for problem in answer.error.problems]


@pytest.mark.parametrize('number', SEGMENT_STEPS_REFUSED)
def test_a_segment_step_limit_outside_its_bound_is_a_value_out_of_bound_of_the_version_at_check_and_create_not_a_raise(
    number: int,
) -> None:
    refusal = _segment_steps(number)
    expected = (OUT_OF_BOUND, refusal.subject, refusal.detail)
    assert expected in _problems(perennial.check(refusal.definitions))
    assert expected in _problems(perennial.AsyncPerennial.create(refusal.definitions, database=perennial.Database(url=URL)))


@pytest.mark.parametrize('number', SEGMENT_STEPS_REFUSED)
def test_a_segment_step_limit_outside_its_bound_is_one_problem_at_check_and_create(number: int) -> None:
    _refused_once_at_check_and_create(_segment_steps(number))


# --- the task options that the bridge turned into empty stored options -------------------------------------------


class _Busy(perennial.Error, code='DECL_BUSY'):
    note: str


def _retrying_task(name: str, retry: perennial.Retry) -> perennial.Task[Num, int, _Busy]:
    @perennial.task(
        name,
        execution=perennial.Execution.SHARED,
        timeout=10 * SECOND,
        cancel_grace=SECOND,
        retry=retry,
        retention=WEEK,
    )
    async def body(attempt: perennial.AsyncAttempt, value: Num) -> perennial.TaskResult[int, _Busy]:
        _ = attempt
        return perennial.Ok(value.n)

    return body


HALF_SECOND: Final = timedelta(milliseconds=500)

REFUSED_OPTIONS: Final[list[Any]] = [
    pytest.param(
        perennial.Retry.fixed(max_attempts=3, delay=HALF_SECOND, on=(_Busy,)),
        OUT_OF_BOUND,
        _detail('interval_micros', 500_000, RETRY_WAIT_BOUND),
        id='fixed-delay-below-1s',
    ),
    pytest.param(
        perennial.Retry.fixed(max_attempts=3, delay=SECOND, on=(_Busy,), jitter_pct=101),
        OUT_OF_BOUND,
        _detail('jitter_percent', 101, JITTER_BOUND),
        id='jitter-101',
    ),
    pytest.param(
        perennial.Retry.exponential(max_attempts=3, base=HALF_SECOND, max_delay=10 * SECOND, jitter_pct=0, on=(_Busy,)),
        OUT_OF_BOUND,
        _detail('base_micros', 500_000, RETRY_WAIT_BOUND),
        id='exponential-base-below-1s',
    ),
    pytest.param(
        perennial.Retry.exponential(max_attempts=3, base=SECOND, max_delay=timedelta(0), jitter_pct=0, on=(_Busy,)),
        NOT_ABOVE_ZERO,
        _not_above_zero_detail('max_delay_micros', 0),
        id='exponential-max-delay-0',
    ),
]
"""Each retry option outside its bound, with the code of its cause: a length of zero is `DURATION_NOT_ABOVE_ZERO`, a
number above zero outside its bound `VALUE_OUT_OF_BOUND`."""


@pytest.mark.parametrize(('retry', 'code', 'detail'), REFUSED_OPTIONS)
def test_a_retry_option_outside_its_bound_is_one_problem_of_the_task_with_the_code_of_its_cause_at_check_and_at_create(
    retry: perennial.Retry, code: perennial.CheckProblemCode, detail: str
) -> None:
    task = _retrying_task('decl_retry_option', retry)
    _refused_once_at_check_and_create(Refusal(perennial.Definitions(tasks=(task,)), 'task decl_retry_option', detail, code))


# --- the cluster settings: part of the definitions ------------------------------------------------------------------


def _worker() -> perennial.Worker:
    processes = perennial.SharedAsyncProcesses(count=1, seats_per_process=1, max_drain_time=5 * SECOND)
    return perennial.Worker('w', shared_async=processes)


CLUSTER_SETTINGS: Final[list[Any]] = [
    pytest.param(lambda n: perennial.Cluster(stored_value_limit=perennial.StoredValueLimit.at_most_bytes(n)), 'stored_value_limit', STORED_VALUE_BOUND, id='stored_value_limit'),
    pytest.param(lambda n: perennial.Cluster(batches_at_once=n), 'batches_at_once', BATCHES_BOUND, id='batches_at_once'),
    pytest.param(
        lambda n: perennial.Cluster(lock_entries_for_other_apps=n), 'lock_entries_for_other_apps', LOCK_ENTRIES_BOUND, id='lock_entries'
    ),
    pytest.param(lambda n: perennial.Cluster(cluster_cap=perennial.Cap.at_most(n)), 'cluster_cap', CAP_BOUND, id='cluster_cap'),
]


@pytest.mark.parametrize('number', WIDE_NUMBERS)
@pytest.mark.parametrize(('cluster', 'field', 'bound'), CLUSTER_SETTINGS)
def test_a_cluster_setting_outside_64_bits_is_one_value_out_of_bound_of_the_cluster_settings_at_create(
    cluster: Callable[[int], perennial.Cluster], field: str, bound: str, number: int
) -> None:
    created = perennial.AsyncPerennial.create(
        perennial.Definitions(tasks=(ok_task,), cluster=cluster(number)), database=perennial.Database(url=URL), worker=_worker()
    )
    assert _only_problem(created) == (OUT_OF_BOUND, 'cluster settings', _detail(field, number, bound))
