# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportPrivateUsage=false
"""`TestRuntime.create` on the test database answers a program that the check refuses with the refusal of `perennial.check`:
the same codes, never a hang and never a defect. Programs: a workflow name listed under two forms (create waited forever:
a panic in the conversion of its answer left the awaited future pending), the blueprint mistakes of a graph builder that
the check panicked on, a retry policy outside 2 to 32,767 attempts (the client coerced the count), a declaration number
outside 64 bits (the bridge raised `OverflowError`), and a retry option outside its bound (the bridge built empty stored
options of it and create accepted it). `AsyncPerennial.create` with a worker answers a cluster setting outside 64 bits
with one problem of the cluster settings.

One cause, one code, every problem reported: a negative run deadline (`DURATION_NOT_ABOVE_ZERO`; the bridge raised
`OverflowError`), a cluster window of 36 hours (`DURATION_NOT_WHOLE_DAYS`; the client cut it to 1 day), a signal with
two buffer limits on two versions (`SIGNAL_BUFFER_LIMIT_CONFLICT`; the client kept the first limit), two queues of one
name with different priorities (`QUEUE_NAME_REPEATED`; the client kept the first queue), and a shared `def` task with a
cancel grace (`CANCEL_GRACE_ON_BLOCKING_SHARED_TASK`, from the core), an empty task name (`NAME_INVALID`; the bridge
raised `ValueError`), each alone and all in one program, and a run limit name with a lone surrogate (`TEXT_NOT_UTF8`; the
bridge raised `UnicodeEncodeError`), alone: the core cannot read such a program, so the client answers its own problems
only. A fixed retry
policy with 2 waits has no Python form (`Retry.fixed` takes one `delay`): its code is pinned at the bridge in
`tests/unit/test_definitions_reach_the_check_as_declared.py`."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final, Never, cast

import pytest

import perennial
from perennial import AllOf, AsyncWorkflowContext, GraphBuilder, GraphEnd, WorkflowResult, values_of
from tests.flow_support import Num, ok_task
from tests.unit.test_declared_numbers_reach_the_check import (
    CLUSTER_SETTINGS,
    REFUSED_OPTIONS,
    WIDE_DECLARATIONS,
    Refusal,
    _detail,
    _retrying_task,
    _worker,
)
from tests.unit.test_graph_builder import _RET, _WF_EXEC, _ListIn, _StepIn, _g_child, _g_step, _g_sum
from tests.unit.test_pt_graph_check import _graph

CREATE_ANSWER_BOUND_SECONDS: Final = 20.0
"""The bound of the wait for one `create` that is refused by its check (no worker boots): a refused create answers in
well under a second; a create that hangs fails the test at the bound instead of hanging the suite."""

SLEEP: Final = timedelta(seconds=1)


async def _durable_body(ctx: AsyncWorkflowContext, data: _StepIn) -> WorkflowResult[int]:
    _ = ctx
    return perennial.Ok(data.value)


def _definitions(*workflows: perennial.AnyWorkflow, tasks: tuple[perennial.AnyTask, ...] = ()) -> perennial.Definitions:
    return perennial.Definitions(tasks=(_g_step, _g_sum, *tasks), workflows=(_g_child, *workflows))


def _check_codes(definitions: perennial.Definitions) -> list[str]:
    checked = perennial.check(definitions)
    # guarantee: K11
    assert isinstance(checked, perennial.Err) and isinstance(checked.error, perennial.InvalidConfig), checked
    return sorted(problem.code.value for problem in checked.error.problems)


async def _create_codes(definitions: perennial.Definitions, url: str) -> list[str]:
    created = await asyncio.wait_for(perennial.TestRuntime.create(definitions, url=url), CREATE_ANSWER_BOUND_SECONDS)
    assert isinstance(created, perennial.Err) and isinstance(created.error, perennial.InvalidConfig), created
    return sorted(problem.code.value for problem in created.error.problems)


def _name_under_two_forms() -> perennial.Definitions:
    durable = perennial.durable_function(
        'ccc_two_forms', version=1, **_WF_EXEC, deadline=perennial.RunDeadline.after(timedelta(minutes=5)), retention=_RET
    )(_durable_body)

    def build(g: GraphBuilder, data: _StepIn) -> GraphEnd[int]:
        node = g.task('n', _g_step, data)
        return g.end(output=node, completes_when=AllOf(node))

    as_graph = perennial.graph(
        'ccc_two_forms',
        version=2,
        **_WF_EXEC,
        deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
        retention=_RET,
        check_inputs=(_StepIn(label='x', value=1),),
    )(build)
    return _definitions(durable, as_graph)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_create_of_a_name_under_two_forms_answers_the_refusal_of_the_check(db_url: str) -> None:
    definitions = _name_under_two_forms()
    expected = _check_codes(definitions)
    assert 'WORKFLOW_FORM_MISMATCH' in expected, expected
    assert await _create_codes(definitions, db_url) == expected


def _empty_end_join(g: GraphBuilder, data: _StepIn) -> GraphEnd[int]:
    a = g.task('a', _g_step, data)
    members: list[Any] = []
    return g.end(output=a, completes_when=AllOf(*members))


def _dependency_twice(g: GraphBuilder, data: _StepIn) -> GraphEnd[int]:
    a = g.task('a', _g_step, data)
    b = g.task('b', _g_step, data, waits_for=AllOf(a, a))
    return g.end(output=b, completes_when=AllOf(b))


def _output_sleep(g: GraphBuilder, data: _StepIn) -> GraphEnd[int]:
    a = g.task('a', _g_step, data)
    pause = g.sleep('s', SLEEP, waits_for=AllOf(a))
    return g.end(output=pause, completes_when=AllOf(pause))  # pyright: ignore[reportArgumentType,reportReturnType] -- a sleep as the output  # SAFETY: a sleep as the output of a graph, which the type refuses; built on purpose


def _value_of_sleep(g: GraphBuilder, data: _StepIn) -> GraphEnd[int]:
    a = g.task('a', _g_step, data)
    pause = g.sleep('s', SLEEP, waits_for=AllOf(a))
    # SAFETY: a sleep node is not a task node; the test passes it as a task node on purpose to pin the check code.
    sleep_node = cast('perennial.WorkNode[int, object]', pause)
    reader = g.task('r', _g_sum, _ListIn(items=values_of([sleep_node])), waits_for=AllOf(pause))
    return g.end(output=reader, completes_when=AllOf(reader))


BLUEPRINT_MISTAKES: Final[list[Any]] = [
    pytest.param(_empty_end_join, 'GRAPH_JOIN_WITHOUT_MEMBERS', id='empty_end_join'),
    pytest.param(_dependency_twice, 'GRAPH_JOIN_MEMBER_REPEATED', id='dependency_twice'),
    pytest.param(_output_sleep, 'OUTPUT_NODE_HAS_NO_VALUE', id='output_sleep'),
    pytest.param(_value_of_sleep, 'NODE_VALUE_OF_NODE_WITHOUT_VALUE', id='value_of_sleep'),
]


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize(('build', 'code'), BLUEPRINT_MISTAKES)
async def test_create_of_a_graph_with_a_blueprint_mistake_answers_its_code(
    build: Callable[[GraphBuilder, _StepIn], GraphEnd[int]], code: str, db_url: str
) -> None:
    definitions = _definitions(_graph(f'ccc_{code.lower()}', build))
    assert _check_codes(definitions) == [code]
    assert await _create_codes(definitions, db_url) == [code]


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('attempts', [1, 32_768])
async def test_create_of_a_retry_policy_outside_its_attempts_answers_value_out_of_bound(
    attempts: int, db_url: str
) -> None:
    @perennial.task(
        'ccc_retrying',
        execution=perennial.Execution.SHARED,
        timeout=timedelta(seconds=10),
        retry=perennial.Retry.fixed(max_attempts=attempts, delay=timedelta(seconds=1), on=(perennial.BuiltInCode.TASK_TIMEOUT,)),
        retention=_RET,
    )
    async def retrying(attempt: perennial.AsyncAttempt, data: _StepIn) -> perennial.TaskResult[int]:
        _ = attempt
        return perennial.Ok(data.value)

    definitions = _definitions(tasks=(retrying,))
    assert _check_codes(definitions) == ['VALUE_OUT_OF_BOUND']
    assert await _create_codes(definitions, db_url) == ['VALUE_OUT_OF_BOUND']


Problem = tuple[str, str, str]

WIDE: Final = 2**70
"""A declaration number far outside the signed 64-bit range."""


def _check_problems(definitions: perennial.Definitions) -> list[Problem]:
    checked = perennial.check(definitions)
    assert isinstance(checked, perennial.Err) and isinstance(checked.error, perennial.InvalidConfig), checked
    return [(problem.code.value, problem.subject.text, problem.detail) for problem in checked.error.problems]


def _problems_of(created: perennial.Ok[object] | perennial.Err[object]) -> list[Problem]:
    assert isinstance(created, perennial.Err) and isinstance(created.error, perennial.InvalidConfig), created
    return [(problem.code.value, problem.subject.text, problem.detail) for problem in created.error.problems]


async def _test_runtime_problems(definitions: perennial.Definitions, url: str) -> list[Problem]:
    created = await asyncio.wait_for(perennial.TestRuntime.create(definitions, url=url), CREATE_ANSWER_BOUND_SECONDS)
    return _problems_of(created)


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('declare', WIDE_DECLARATIONS)
async def test_create_of_a_declaration_number_outside_64_bits_answers_one_value_out_of_bound_of_its_field(
    declare: Callable[[int], Refusal], db_url: str
) -> None:
    refusal = declare(WIDE)
    expected = [(refusal.code.value, refusal.subject, refusal.detail)]
    assert _check_problems(refusal.definitions) == expected
    assert await _test_runtime_problems(refusal.definitions, db_url) == expected


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize(('retry', 'code', 'detail'), REFUSED_OPTIONS)
async def test_create_of_a_retry_option_outside_its_bound_answers_the_code_of_its_cause_instead_of_starting(
    retry: perennial.Retry, code: perennial.CheckProblemCode, detail: str, db_url: str
) -> None:
    definitions = perennial.Definitions(tasks=(_retrying_task('ccc_retry_option', retry),))
    expected = [(code.value, 'task ccc_retry_option', detail)]
    assert _check_problems(definitions) == expected
    assert await _test_runtime_problems(definitions, db_url) == expected


@pytest.mark.e2e
@pytest.mark.parametrize(('cluster', 'field', 'bound'), CLUSTER_SETTINGS)
def test_create_with_a_worker_of_a_cluster_setting_outside_64_bits_answers_one_problem_of_the_cluster_settings(
    cluster: Callable[[int], perennial.Cluster], field: str, bound: str, db_url: str
) -> None:
    created = perennial.AsyncPerennial.create(
        perennial.Definitions(tasks=(ok_task,), cluster=cluster(WIDE)), database=perennial.Database(url=db_url), worker=_worker()
    )
    assert _problems_of(created) == [('VALUE_OUT_OF_BOUND', 'cluster settings', _detail(field, WIDE, bound))]


# --- one cause, one code, every problem reported ---------------------------------------------------------------------

Expected = tuple[str, str, str]


def _negative_run_deadline() -> tuple[tuple[Any, ...], tuple[Any, ...], Expected]:
    durable = perennial.durable_function(
        'ccc_negative_deadline', version=1, **_WF_EXEC, deadline=perennial.RunDeadline.after(timedelta(seconds=-5)), retention=_RET
    )(_durable_body)
    detail = '`run_deadline` is -5000000; a duration is above zero'
    return (), (durable,), ('DURATION_NOT_ABOVE_ZERO', 'workflow ccc_negative_deadline version 1', detail)


def _signal_class(name: str, buffer_limit: int) -> type[perennial.AnySignal]:
    @perennial.signal(name, buffer_limit=buffer_limit)
    @dataclass(frozen=True)
    class Sig(perennial.Signal):
        note: str

    return Sig


def _signal_with_two_limits() -> tuple[tuple[Any, ...], tuple[Any, ...], Expected]:
    versions = tuple(
        perennial.durable_function(
            'ccc_signal_limits',
            version=version,
            **_WF_EXEC,
            deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
            retention=_RET,
            signals=(_signal_class('ccc.approval', limit),),
        )(_durable_body)
        for version, limit in ((1, 2), (2, 3))
    )
    expected = ('SIGNAL_BUFFER_LIMIT_CONFLICT', 'workflow ccc_signal_limits', 'signal `ccc.approval` is declared with the buffer limits [2, 3]')
    return (), versions, expected


def _queue_task(name: str, priority: int) -> perennial.Task[Num, int, Never]:
    @perennial.task(
        name,
        execution=perennial.Execution.SHARED,
        timeout=timedelta(seconds=10),
        retry=perennial.Retry.none(),
        retention=_RET,
        queue=perennial.Queue('ccc_shared_q', priority=priority),
    )
    async def body(attempt: perennial.AsyncAttempt, value: Num) -> perennial.TaskResult[int]:
        _ = attempt
        return perennial.Ok(value.n)

    return body


def _queue_with_two_priorities() -> tuple[tuple[Any, ...], tuple[Any, ...], Expected]:
    tasks = (_queue_task('ccc_q_first', 1), _queue_task('ccc_q_second', 2))
    return tasks, (), ('QUEUE_NAME_REPEATED', 'queues', '`ccc_shared_q` is declared more than once')


def _def_task_with_grace() -> tuple[tuple[Any, ...], tuple[Any, ...], Expected]:
    @perennial.task(
        'ccc_def_grace',
        execution=perennial.Execution.SHARED,
        timeout=timedelta(seconds=10),
        cancel_grace=timedelta(seconds=1),
        retry=perennial.Retry.none(),
        retention=_RET,
    )
    def body(attempt: perennial.Attempt, value: Num) -> perennial.TaskResult[int]:
        _ = attempt
        return perennial.Ok(value.n)

    detail = (
        '`cancel_grace_micros` is 1000000; a blocking task of the shared mode runs on a thread seat, which cannot be '
        'cancelled, and takes no cancel grace'
    )
    return (body,), (), ('CANCEL_GRACE_ON_BLOCKING_SHARED_TASK', 'task ccc_def_grace', detail)


def _empty_task_name() -> tuple[tuple[Any, ...], tuple[Any, ...], Expected]:
    return (_queue_task('', 1),), (), ('NAME_INVALID', 'task ', 'a name is 1 to 255 bytes; the name `` has 0 bytes')


def _run_limit_with_lone_surrogate() -> tuple[tuple[Any, ...], tuple[Any, ...], Expected]:
    name = 'ccc_limit\ud800'
    limit = perennial.RunLimit(name, initial_max_open=1, when_full=perennial.WhenFull.WAIT)

    @perennial.task(
        'ccc_limited',
        execution=perennial.Execution.SHARED,
        timeout=timedelta(seconds=10),
        retry=perennial.Retry.none(),
        retention=_RET,
        run_limit=limit,
    )
    async def body(attempt: perennial.AsyncAttempt, value: Num) -> perennial.TaskResult[int]:
        _ = attempt
        return perennial.Ok(value.n)

    return (body,), (), ('TEXT_NOT_UTF8', 'run limit name', 'the run limit name has a lone surrogate that UTF-8 cannot encode')


EVERY_CAUSE_PROGRAMS: Final = (
    _negative_run_deadline,
    _signal_with_two_limits,
    _queue_with_two_priorities,
    _def_task_with_grace,
    _empty_task_name,
)
"""The programs whose causes the core reads: in one program, each gives its one problem."""

ONE_CAUSE_PROGRAMS: Final[list[Any]] = [
    *(pytest.param(declare, id=declare.__name__.strip('_').replace('_', '-')) for declare in EVERY_CAUSE_PROGRAMS),
    pytest.param(_run_limit_with_lone_surrogate, id='run-limit-with-lone-surrogate'),
]


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('declare', ONE_CAUSE_PROGRAMS)
async def test_create_of_a_program_with_one_cause_answers_one_problem_with_its_code(
    declare: Callable[[], tuple[tuple[Any, ...], tuple[Any, ...], Expected]], db_url: str
) -> None:
    tasks, workflows, expected = declare()
    definitions = _definitions(*workflows, tasks=tasks)
    assert _check_problems(definitions) == [expected]
    assert await _test_runtime_problems(definitions, db_url) == [expected]


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_create_of_a_program_with_every_cause_answers_each_problem_once(db_url: str) -> None:
    programs = [declare() for declare in EVERY_CAUSE_PROGRAMS]
    tasks = tuple(task for program_tasks, _, _ in programs for task in program_tasks)
    workflows = tuple(workflow for _, program_workflows, _ in programs for workflow in program_workflows)
    definitions = _definitions(*workflows, tasks=tasks)
    expected = sorted(problem for _, _, problem in programs)
    assert sorted(_check_problems(definitions)) == expected
    assert sorted(await _test_runtime_problems(definitions, db_url)) == expected


@pytest.mark.e2e
def test_create_with_a_worker_of_a_cluster_window_of_36_hours_answers_one_duration_not_whole_days(db_url: str) -> None:
    created = perennial.AsyncPerennial.create(
        perennial.Definitions(tasks=(ok_task,), cluster=perennial.Cluster(worker_snapshots=timedelta(hours=36))),
        database=perennial.Database(url=db_url),
        worker=_worker(),
    )
    assert _problems_of(created) == [
        ('DURATION_NOT_WHOLE_DAYS', 'cluster settings', '`worker_snapshot_days` is 1.5; a duration is a whole number of days')
    ]
