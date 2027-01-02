# pyright: reportPrivateUsage=false, reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""The definitions reach the check of the core as they are declared, and each cause is one problem with its own code.

- A cancel grace on a shared task with a `def` body is one `CANCEL_GRACE_ON_BLOCKING_SHARED_TASK` from the core: the
  client sends the seat kind `SHARED_THREAD` and the grace as declared and reports nothing itself.
- A workflow lists the distinct `(name, buffer_limit)` signal pairs and the published value names of all its versions:
  a signal with two buffer limits is one `SIGNAL_BUFFER_LIMIT_CONFLICT`, a version that lists a signal or a published
  value twice is one `SIGNAL_NAME_REPEATED` or `PUBLISHED_VALUE_NAME_REPEATED`.
- Each distinct queue and run limit declaration is listed once: a name with two settings is one `QUEUE_NAME_REPEATED`
  or `RUN_LIMIT_NAME_REPEATED`.
- The default retention is a fact of one `Definitions`: a task or a workflow that is part of two of them has the default
  of each one.
- A cluster window that is not whole days is sent as its days with the fraction: one `DURATION_NOT_WHOLE_DAYS`.
- A task name that the code registry refuses, or a repeated task name, registers no body and raises nothing.
- A text of the definitions that UTF-8 cannot encode is one problem of its owner, and the bridge never reads it.
- A negative deadline length is one `DURATION_NOT_ABOVE_ZERO`, not an `OverflowError` of the bridge.

Expected codes: `spec/model/catalog.toml` (`CheckProblemCode`). Expected subjects and field names: the owners and
fields of the check of the core (`core/src/check/rules/parse.rs`, `parse_task.rs`, `names.rs`).
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final, cast
from zoneinfo import ZoneInfo

import pytest

import perennial
import perennial._core as _core
from perennial.core import compile as compile_mod
from perennial.core.bridge_dict import BridgeDict
from tests.flow_support import Num, ok_task

URL: Final = 'postgresql://u@h/d'
SECOND: Final = timedelta(seconds=1)
WEEK: Final = perennial.Retention.days(7)
SURROGATE: Final = '\ud800'
"""A lone surrogate: a Python `str` that UTF-8 cannot encode."""

Problem = tuple[perennial.CheckProblemCode, str, str]

# SAFETY: a wire dict of the bridge that these tests read and edit by key; the bridge reads each value into its Rust type.
type WireDict = dict[str, Any]


def _problems(answer: perennial.Ok[Any] | perennial.Err[Any]) -> list[Problem]:
    assert isinstance(answer, perennial.Err) and isinstance(answer.error, perennial.InvalidConfig), answer
    return [(problem.code, problem.subject.text, problem.detail) for problem in answer.error.problems]


def _codes(answer: perennial.Ok[Any] | perennial.Err[Any]) -> list[perennial.CheckProblemCode]:
    return [code for code, _, _ in _problems(answer)]


def _check_and_create(definitions: perennial.Definitions) -> tuple[list[Problem], list[Problem]]:
    checked = _problems(perennial.check(definitions))
    created = _problems(perennial.AsyncPerennial.create(definitions, database=perennial.Database(url=URL)))
    return checked, created


def _compiled(definitions: perennial.Definitions) -> WireDict:
    # SAFETY: `compile_app_definitions` returns the wire dict that the bridge reads by key; the test reads it by the same keys.
    return cast('WireDict', compile_mod.compile_app_definitions(definitions))


def _check_inputs(definitions: perennial.Definitions) -> WireDict:
    # SAFETY: `compile_check_inputs` returns the wire dict that the bridge reads by key; the test edits it by the same keys.
    return cast('WireDict', compile_mod.compile_check_inputs(definitions))


def _app_code(definitions: perennial.Definitions) -> WireDict:
    # SAFETY: `compile_app_code` returns the wire dict that the bridge reads by key; the test reads it by the same keys.
    return cast('WireDict', compile_mod.compile_app_code(definitions))


def _core_check(inputs: WireDict) -> WireDict:
    # SAFETY: the answer of `check_definitions` is a dict with `ok` and, when refused, `problems`: dicts of text.
    return cast('WireDict', _core.check_definitions(inputs))


def _shared_task(
    name: str,
    *,
    queue: perennial.Queue = perennial.Queue.DEFAULT,
    run_limit: perennial.RunLimit | perennial.KeyedRunLimit | None = None,
    published: tuple[perennial.AnyPublishedValue, ...] = (),
    retry: perennial.Retry | None = None,
) -> perennial.Task[Num, int, Any]:
    @perennial.task(
        name,
        execution=perennial.Execution.SHARED,
        timeout=10 * SECOND,
        cancel_grace=SECOND,
        retry=retry if retry is not None else perennial.Retry.none(),
        retention=WEEK,
        queue=queue,
        run_limit=run_limit,
        published=published,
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
    published: tuple[perennial.AnyPublishedValue, ...] = (),
    deadline: timedelta = timedelta(minutes=5),
    end_hooks: tuple[perennial.EndHook, ...] = (),
    other_targets: tuple[perennial.AnyTask | perennial.AnyWorkflow, ...] = (),
    run_limit: perennial.RunLimit | perennial.KeyedRunLimit | None = None,
) -> perennial.DurableFunction[int, int, Any]:
    @perennial.durable_function(
        name,
        version=version,
        execution=perennial.Execution.SHARED,
        deadline=perennial.RunDeadline.after(deadline),
        retention=WEEK,
        signals=signals,
        published=published,
        end_hooks=end_hooks,
        other_targets=other_targets,
        run_limit=run_limit,
    )
    async def body(ctx: perennial.AsyncWorkflowContext, value: int) -> perennial.WorkflowResult[int]:
        _ = ctx
        return perennial.Ok(value)

    return body


def _signal(
    name: str, buffer_limit: int, match_key: perennial.MatchKey = perennial.MatchKey.NOT_TAKEN
) -> type[perennial.AnySignal]:
    @perennial.signal(name, buffer_limit=buffer_limit, match_key=match_key)
    @dataclass(frozen=True)
    class Sig(perennial.Signal):
        note: str

    return Sig


# --- the cancel grace of a blocking shared task: a rule of the core --------------------------------------------------


@perennial.task(
    'rcd_def_with_grace',
    execution=perennial.Execution.SHARED,
    timeout=10 * SECOND,
    cancel_grace=SECOND,
    retry=perennial.Retry.none(),
    retention=WEEK,
)
def _def_with_grace(attempt: perennial.Attempt, value: Num) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value.n)


def test_the_compiled_task_carries_the_thread_seat_and_the_grace_as_declared() -> None:
    (task,) = _compiled(perennial.Definitions(tasks=(_def_with_grace,)))['tasks']
    assert (task['execution_mode'], task['cancel_grace_micros']) == ('SHARED_THREAD', 1_000_000)


def test_a_cancel_grace_on_a_def_body_is_one_problem_of_the_core_at_check_and_create() -> None:
    checked, created = _check_and_create(perennial.Definitions(tasks=(_def_with_grace,)))
    for problems in (checked, created):
        ((code, subject, detail),) = problems
        assert (code, subject) == (perennial.CheckProblemCode.CANCEL_GRACE_ON_BLOCKING_SHARED_TASK, 'task rcd_def_with_grace')
        assert '`cancel_grace_micros` is 1000000' in detail, detail


# --- the merge of the versions of a workflow -------------------------------------------------------------------------


def test_a_signal_with_two_buffer_limits_on_two_versions_is_two_entries_and_one_conflict() -> None:
    v1 = _durable('rcd_signals', version=1, signals=(_signal('rcd.s', 2),))
    v2 = _durable('rcd_signals', version=2, signals=(_signal('rcd.s', 3),))
    definitions = perennial.Definitions(workflows=(v1, v2))
    (workflow,) = _compiled(definitions)['workflows']
    assert workflow['signals'] == [
        {'name': 'rcd.s', 'buffer_limit': 2, 'match_key_rule': 'NOT_TAKEN'},
        {'name': 'rcd.s', 'buffer_limit': 3, 'match_key_rule': 'NOT_TAKEN'},
    ]
    assert _codes(perennial.check(definitions)) == [perennial.CheckProblemCode.SIGNAL_BUFFER_LIMIT_CONFLICT]


def test_a_signal_with_two_match_key_rules_on_two_versions_is_one_conflict() -> None:
    v1 = _durable('rcd_rules', version=1, signals=(_signal('rcd.s', 2),))
    v2 = _durable('rcd_rules', version=2, signals=(_signal('rcd.s', 2, perennial.MatchKey.REQUIRED),))
    ((code, subject, detail),) = _check_and_create(perennial.Definitions(workflows=(v1, v2)))[0]
    assert (code, subject) == (perennial.CheckProblemCode.SIGNAL_MATCH_KEY_RULE_CONFLICT, 'workflow rcd_rules')
    assert detail == 'signal `rcd.s` is declared with the match key rules [NOT_TAKEN, REQUIRED]'


def test_a_signal_that_differs_in_the_limit_and_in_the_rule_is_two_conflicts() -> None:
    v1 = _durable('rcd_both', version=1, signals=(_signal('rcd.s', 2),))
    v2 = _durable('rcd_both', version=2, signals=(_signal('rcd.s', 3, perennial.MatchKey.REQUIRED),))
    assert _codes(perennial.check(perennial.Definitions(workflows=(v1, v2)))) == [
        perennial.CheckProblemCode.SIGNAL_BUFFER_LIMIT_CONFLICT,
        perennial.CheckProblemCode.SIGNAL_MATCH_KEY_RULE_CONFLICT,
    ]


def test_one_signal_pair_on_two_versions_is_one_entry() -> None:
    v1 = _durable('rcd_same_signal', version=1, signals=(_signal('rcd.same', 2),))
    v2 = _durable('rcd_same_signal', version=2, signals=(_signal('rcd.same', 2),))
    definitions = perennial.Definitions(workflows=(v1, v2))
    (workflow,) = _compiled(definitions)['workflows']
    assert workflow['signals'] == [{'name': 'rcd.same', 'buffer_limit': 2, 'match_key_rule': 'NOT_TAKEN'}]
    assert isinstance(perennial.check(definitions), perennial.Ok)


def test_a_version_that_lists_a_signal_twice_sends_both_and_is_one_signal_name_repeated() -> None:
    signal = _signal('rcd.twice', 2)
    definitions = perennial.Definitions(workflows=(_durable('rcd_signal_twice', signals=(signal, signal)),))
    (version,) = _compiled(definitions)['workflow_versions']
    assert version['signals'] == ['rcd.twice', 'rcd.twice']
    assert _codes(perennial.check(definitions)) == [perennial.CheckProblemCode.SIGNAL_NAME_REPEATED]


def test_a_published_value_of_two_versions_is_one_name_and_a_version_that_lists_it_twice_is_one_repeat() -> None:
    progress = perennial.PublishedValue('rcd_progress', int)
    once = perennial.Definitions(
        workflows=(
            _durable('rcd_published', version=1, published=(progress,)),
            _durable('rcd_published', version=2, published=(progress,)),
        )
    )
    (workflow,) = _compiled(once)['workflows']
    assert workflow['published_value_names'] == ['rcd_progress']
    assert isinstance(perennial.check(once), perennial.Ok)
    twice = perennial.Definitions(
        workflows=(
            _durable('rcd_published_twice', version=1, published=(progress,)),
            _durable('rcd_published_twice', version=2, published=(progress, progress)),
        )
    )
    (workflow,) = _compiled(twice)['workflows']
    assert workflow['published_value_names'] == ['rcd_progress', 'rcd_progress']
    assert _codes(perennial.check(twice)) == [perennial.CheckProblemCode.PUBLISHED_VALUE_NAME_REPEATED]


# --- queues and run limits: each distinct declaration once ----------------------------------------------------------


def test_two_queues_of_one_name_with_different_priorities_are_two_entries_and_one_queue_name_repeated() -> None:
    definitions = perennial.Definitions(
        tasks=(
            _shared_task('rcd_q1', queue=perennial.Queue('rcd_q', priority=1)),
            _shared_task('rcd_q2', queue=perennial.Queue('rcd_q', priority=2)),
        )
    )
    queues = _compiled(definitions)['queues']
    assert [(queue['name'], queue['priority']) for queue in queues] == [('rcd_q', 1), ('rcd_q', 2)]
    checked, created = _check_and_create(definitions)
    expected = [(perennial.CheckProblemCode.QUEUE_NAME_REPEATED, 'queues', '`rcd_q` is declared more than once')]
    assert checked == expected
    assert created == expected


def test_one_queue_declared_by_two_tasks_is_one_entry() -> None:
    queue = perennial.Queue('rcd_same_q', priority=4)
    definitions = perennial.Definitions(tasks=(_shared_task('rcd_sq1', queue=queue), _shared_task('rcd_sq2', queue=queue)))
    queues = _compiled(definitions)['queues']
    assert [queue['name'] for queue in queues] == ['rcd_same_q']
    assert isinstance(perennial.check(definitions), perennial.Ok)


def test_two_run_limits_of_one_name_with_different_settings_are_two_entries_and_one_run_limit_name_repeated() -> None:
    first = perennial.RunLimit('rcd_limit', initial_max_open=1, when_full=perennial.WhenFull.WAIT)
    second = perennial.RunLimit('rcd_limit', initial_max_open=2, when_full=perennial.WhenFull.WAIT)
    definitions = perennial.Definitions(
        tasks=(_shared_task('rcd_l1', run_limit=first), _shared_task('rcd_l2', run_limit=second))
    )
    limits = _compiled(definitions)['run_limits']
    assert [(limit['name'], limit['initial_max_open']) for limit in limits] == [('rcd_limit', 1), ('rcd_limit', 2)]
    checked, created = _check_and_create(definitions)
    expected = [(perennial.CheckProblemCode.RUN_LIMIT_NAME_REPEATED, 'run limits', '`rcd_limit` is declared more than once')]
    assert checked == expected
    assert created == expected


def test_one_run_limit_used_by_two_tasks_is_one_entry() -> None:
    limit = perennial.RunLimit('rcd_same_limit', initial_max_open=3, when_full=perennial.WhenFull.REFUSE)
    definitions = perennial.Definitions(tasks=(_shared_task('rcd_sl1', run_limit=limit), _shared_task('rcd_sl2', run_limit=limit)))
    limits = _compiled(definitions)['run_limits']
    assert [limit['name'] for limit in limits] == ['rcd_same_limit']
    assert isinstance(perennial.check(definitions), perennial.Ok)


# --- the default retention: a fact of the definitions, not of the shared task or workflow ------------------------------


@perennial.task('rcd_no_retention', execution=perennial.Execution.SHARED, timeout=10 * SECOND)
async def _task_without_retention(attempt: perennial.AsyncAttempt, value: Num) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value.n)


@perennial.durable_function('rcd_no_retention_flow', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.NO_DEADLINE)
async def _flow_without_retention(ctx: perennial.AsyncWorkflowContext, value: int) -> perennial.WorkflowResult[int]:
    _ = ctx
    return perennial.Ok(value)


def _definitions_without_retention(*, default_retention: perennial.Retention | None) -> perennial.Definitions:
    """One task, one workflow and one schedule with no retention of their own; `None` names no default retention."""
    nightly = perennial.Schedule(
        'rcd_nightly',
        target=_task_without_retention,
        input=Num(1),
        pattern=perennial.SchedulePattern.daily(hour=3, minute=0),
        timezone=ZoneInfo('UTC'),
        catch_up=1,
    )
    tasks, workflows, schedules = (_task_without_retention,), (_flow_without_retention,), (nightly,)
    if default_retention is None:
        return perennial.Definitions(tasks=tasks, workflows=workflows, schedules=perennial.ScheduleSet('test', schedules))
    return perennial.Definitions(
        tasks=tasks, workflows=workflows, schedules=perennial.ScheduleSet('test', schedules), default_retention=default_retention
    )


def _retention_days(definitions: perennial.Definitions) -> tuple[list[tuple[str, int]], int]:
    """The family and the days of each retention class, and the days that the schedule names."""
    compiled = _compiled(definitions)
    (schedule,) = compiled['schedule_set']['schedules']
    return [(entry['family'], entry['days']) for entry in compiled['retention_classes']], schedule['target']['retention']['days']


@pytest.mark.parametrize('second_default', [None, perennial.Retention.days(90)], ids=['no default', 'another default'])
def test_a_second_definitions_of_the_same_task_leaves_the_default_retention_of_the_first(
    second_default: perennial.Retention | None,
) -> None:
    first = _definitions_without_retention(default_retention=perennial.Retention.days(30))
    alone = _retention_days(first)
    second = _definitions_without_retention(default_retention=second_default)
    assert alone == ([('TASK', 30), ('WORKFLOW', 30)], 30)
    assert _retention_days(first) == alone
    second_days = 7 if second_default is None else 90
    assert _retention_days(second) == ([('TASK', second_days), ('WORKFLOW', second_days)], second_days)


def test_two_definitions_of_one_task_with_two_default_retentions_both_pass_the_check() -> None:
    first = _definitions_without_retention(default_retention=perennial.Retention.days(30))
    second = _definitions_without_retention(default_retention=None)
    assert isinstance(perennial.check(first), perennial.Ok)
    assert isinstance(perennial.check(second), perennial.Ok)
    assert isinstance(perennial.AsyncPerennial.create(first, database=perennial.Database(url=URL)), perennial.Ok)


# --- the windows of the cluster: whole days, a fraction is sent as it is ------------------------------------------


def _worker() -> perennial.Worker:
    processes = perennial.SharedAsyncProcesses(count=1, seats_per_process=1, max_drain_time=5 * SECOND)
    return perennial.Worker('w', shared_async=processes)


def test_a_cluster_window_of_whole_days_is_an_int_and_a_part_of_a_day_is_its_days_with_the_fraction() -> None:
    cluster = perennial.Cluster(
        worker_snapshots=timedelta(days=2), incident_records=timedelta(hours=36), repeat_records=timedelta(hours=1)
    )
    settings = _compiled(perennial.Definitions(cluster=cluster))['cluster_settings']
    windows = (settings['worker_snapshot_days'], settings['incident_record_days'], settings['request_record_days'])
    assert windows == (2, 1.5, 1 / 24)
    assert [type(window) for window in windows] == [int, float, float]


@pytest.mark.parametrize(
    ('cluster', 'field', 'days'),
    [
        pytest.param(perennial.Cluster(worker_snapshots=timedelta(hours=36)), 'worker_snapshot_days', '1.5', id='worker_snapshots'),
        pytest.param(perennial.Cluster(incident_records=timedelta(days=3, hours=12)), 'incident_record_days', '3.5', id='incident_records'),
        pytest.param(perennial.Cluster(repeat_records=timedelta(hours=12)), 'request_record_days', '0.5', id='repeat_records'),
    ],
)
def test_a_cluster_window_that_is_not_whole_days_is_one_duration_not_whole_days_at_create(
    cluster: perennial.Cluster, field: str, days: str
) -> None:
    created = perennial.AsyncPerennial.create(
        perennial.Definitions(tasks=(ok_task,), cluster=cluster), database=perennial.Database(url=URL), worker=_worker()
    )
    expected = (
        perennial.CheckProblemCode.DURATION_NOT_WHOLE_DAYS,
        'cluster settings',
        f'`{field}` is {days}; a duration is a whole number of days',
    )
    assert _problems(created) == [expected]


def test_a_negative_cluster_window_is_one_duration_not_above_zero_at_create() -> None:
    created = perennial.AsyncPerennial.create(
        perennial.Definitions(tasks=(ok_task,), cluster=perennial.Cluster(worker_snapshots=timedelta(hours=-12))),
        database=perennial.Database(url=URL),
        worker=_worker(),
    )
    assert _problems(created) == [
        (perennial.CheckProblemCode.DURATION_NOT_ABOVE_ZERO, 'cluster settings', '`worker_snapshot_days` is -0.5; a duration is above zero')
    ]


def test_the_bridge_reads_a_float_only_in_a_duration_field() -> None:
    inputs = _check_inputs(perennial.Definitions(tasks=(_shared_task('rcd_float'),)))
    inputs['definitions']['tasks'][0]['timeout_micros'] = 1_500_000.5
    answer = _core_check(inputs)
    assert not answer['ok']
    assert [(p['code'], p['subject']) for p in answer['problems']] == [
        ('DURATION_NOT_WHOLE_MICROSECONDS', 'task rcd_float')
    ]
    inputs['definitions']['tasks'][0]['timeout_micros'] = 10_000_000
    inputs['definitions']['queues'][0]['priority'] = 1.5
    with pytest.raises(ValueError, match='key "priority" must be an int'):
        _core_check(inputs)


def test_the_bridge_reads_a_whole_float_of_a_duration_as_its_whole_number() -> None:
    inputs = _check_inputs(perennial.Definitions(tasks=(_shared_task('rcd_whole_float'),)))
    inputs['definitions']['tasks'][0]['timeout_micros'] = 10_000_000.0
    assert _core_check(inputs)['ok']


# --- the waits of a fixed retry policy --------------------------------------------------------------------------------


def test_the_bridge_sends_the_waits_of_a_fixed_policy_as_given_and_a_count_that_fits_no_retry_is_one_mismatch() -> None:
    """`Retry.fixed` takes one `delay`, so no Python program declares 2 waits; the bridge reads the list of waits as
    given, and the core judges its count (`RETRY_WAIT_COUNT_MISMATCH`: 1 wait, or one wait for each retry)."""
    retry = perennial.Retry.fixed(max_attempts=4, delay=SECOND, on=(perennial.BuiltInCode.TASK_TIMEOUT,))
    inputs = _check_inputs(perennial.Definitions(tasks=(_shared_task('rcd_waits', retry=retry),)))
    backoff = inputs['definitions']['tasks'][0]['retry']['backoff']
    assert backoff == {'kind': 'FIXED', 'intervals_micros': [1_000_000]}
    backoff['intervals_micros'] = [1_000_000, 2_000_000]
    answer = _core_check(inputs)
    assert not answer['ok']
    assert [(p['code'], p['subject'], p['detail']) for p in answer['problems']] == [
        (
            'RETRY_WAIT_COUNT_MISMATCH',
            'task rcd_waits',
            'the fixed retry policy lists 2 waits for 3 retries; it lists 1 wait, or one wait for each retry',
        )
    ]


# --- a child command part that is not UTF-8 -----------------------------------------------------------------------


def test_a_child_command_part_that_is_not_utf8_is_one_text_not_utf8_at_create_not_a_raise(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Python decodes a path of bytes that are not UTF-8 with `surrogateescape` (`os.fsdecode`): the bridge reads the
    part as an OS string and the check of the worker settings refuses it (`TEXT_NOT_UTF8`)."""
    not_utf8 = b'/opt/app-\xff/run.py'.decode('utf-8', 'surrogateescape')

    def launch(_child_preload: perennial.ChildPreload) -> BridgeDict:
        return {'command': {'program': '/usr/bin/python3', 'args': [not_utf8]}, 'preload': None, 'log_level': 'INFO'}

    monkeypatch.setattr(compile_mod, '_default_child_launch', launch)
    created = perennial.AsyncPerennial.create(
        perennial.Definitions(tasks=(ok_task,)), database=perennial.Database(url=URL), worker=_worker()
    )
    assert [(code, subject) for code, subject, _ in _problems(created)] == [
        (perennial.CheckProblemCode.TEXT_NOT_UTF8, 'worker launch.command')
    ]


# --- a task name that the code registry refuses ---------------------------------------------------------------------


def _database_step(name: str) -> perennial.DatabaseStepTask[Num, int, Any]:
    @perennial.database_step_task(name, timeout=10 * SECOND, retry=perennial.Retry.none())
    async def body(tx: perennial.AsyncCallerTransaction, value: Num) -> perennial.DatabaseStepResult[int]:
        _ = tx
        return perennial.Ok(value.n)

    return body


TOO_LONG_NAME: Final = 'n' * 256
"""A name one byte above the 255 bytes of a registered name (spec: names are 1 to 255 bytes)."""


@pytest.mark.parametrize(
    ('declare', 'subject'),
    [
        pytest.param(lambda: _shared_task(''), 'task ', id='queued-empty'),
        pytest.param(lambda: _database_step(''), 'task ', id='database-step-empty'),
        pytest.param(lambda: _database_step(TOO_LONG_NAME), f'task {TOO_LONG_NAME}', id='database-step-256-bytes'),
    ],
)
def test_a_task_name_that_the_code_registry_refuses_is_one_name_invalid_not_a_raise(
    declare: Callable[[], perennial.AnyTask], subject: str
) -> None:
    definitions = perennial.Definitions(tasks=(declare(),))
    checked, created = _check_and_create(definitions)
    for problems in (checked, created):
        assert [(code, problem_subject) for code, problem_subject, _ in problems] == [
            (perennial.CheckProblemCode.NAME_INVALID, subject)
        ]


@perennial.task(
    'rcd_twice',
    execution=perennial.Execution.SHARED,
    timeout=10 * SECOND,
    retry=perennial.Retry.none(),
    retention=WEEK,
)
def _second_body_of_rcd_twice(attempt: perennial.Attempt, value: Num) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value.n)


def test_the_code_of_a_repeated_task_name_holds_the_first_body() -> None:
    code = _app_code(perennial.Definitions(tasks=(_shared_task('rcd_twice'), _second_body_of_rcd_twice)))
    assert [(name, entry['is_blocking']) for name, entry in code['tasks'].items()] == [('rcd_twice', False)]


def test_a_repeated_task_name_is_one_task_name_repeated() -> None:
    definitions = perennial.Definitions(tasks=(_shared_task('rcd_repeated'), _shared_task('rcd_repeated')))
    checked, created = _check_and_create(definitions)
    for problems in (checked, created):
        assert [code for code, _, _ in problems] == [perennial.CheckProblemCode.TASK_NAME_REPEATED]


def test_a_task_name_of_a_queued_task_and_a_database_step_is_one_task_name_repeated() -> None:
    definitions = perennial.Definitions(tasks=(_shared_task('rcd_two_kinds'), _database_step('rcd_two_kinds')))
    code = _app_code(definitions)
    assert (list(code['tasks']), list(code['database_steps'])) == (['rcd_two_kinds'], ['rcd_two_kinds'])
    checked, created = _check_and_create(definitions)
    for problems in (checked, created):
        assert [code for code, _, _ in problems] == [perennial.CheckProblemCode.TASK_NAME_REPEATED]


# --- a text that UTF-8 cannot encode never reaches the bridge -------------------------------------------------------


@dataclass(frozen=True)
class Unreadable:
    """A program with one text that UTF-8 cannot encode, and the one problem that names its owner."""

    definitions: perennial.Definitions
    code: perennial.CheckProblemCode
    subject: str


def _run_limit_name() -> Unreadable:
    limit = perennial.RunLimit(f'rcd{SURROGATE}', initial_max_open=1, when_full=perennial.WhenFull.WAIT)
    task = _shared_task('rcd_limited', run_limit=limit)
    return Unreadable(perennial.Definitions(tasks=(task,)), perennial.CheckProblemCode.TEXT_NOT_UTF8, 'run limit name')


@dataclass(frozen=True)
class _Keyed:
    account: str


def _run_limit_key_field() -> Unreadable:
    limit = perennial.RunLimit('rcd_keyed', initial_max_open=1, when_full=perennial.WhenFull.WAIT)
    keyed = limit.per_key(field=f'acc{SURROGATE}')

    @perennial.task(
        'rcd_keyed_task',
        execution=perennial.Execution.SHARED,
        timeout=10 * SECOND,
        retry=perennial.Retry.none(),
        retention=WEEK,
        run_limit=keyed,
    )
    async def task(attempt: perennial.AsyncAttempt, data: _Keyed) -> perennial.TaskResult[int]:
        _ = attempt
        return perennial.Ok(len(data.account))

    return Unreadable(perennial.Definitions(tasks=(task,)), perennial.CheckProblemCode.TEXT_NOT_UTF8, 'run limit rcd_keyed key field')


def _signal_name() -> Unreadable:
    workflow = _durable('rcd_signal_text', signals=(_signal(f'rcd.{SURROGATE}', 2),))
    return Unreadable(perennial.Definitions(workflows=(workflow,)), perennial.CheckProblemCode.TEXT_NOT_UTF8, 'workflow rcd_signal_text signal name')


def _task_published_value() -> Unreadable:
    task = _shared_task('rcd_published_text', published=(perennial.PublishedValue(f'p{SURROGATE}', int),))
    return Unreadable(perennial.Definitions(tasks=(task,)), perennial.CheckProblemCode.TEXT_NOT_UTF8, 'task rcd_published_text published value name')


def _workflow_published_value() -> Unreadable:
    workflow = _durable('rcd_wf_published_text', published=(perennial.PublishedValue(f'p{SURROGATE}', int),))
    return Unreadable(
        perennial.Definitions(workflows=(workflow,)), perennial.CheckProblemCode.TEXT_NOT_UTF8, 'workflow rcd_wf_published_text published value name'
    )


def _wait_target() -> Unreadable:
    workflow = _durable('rcd_waits_text', other_targets=(_shared_task(f'rcd_target{SURROGATE}'),))
    return Unreadable(
        perennial.Definitions(workflows=(workflow,)), perennial.CheckProblemCode.TEXT_NOT_UTF8, 'workflow rcd_waits_text version 1 wait target name'
    )


def _hook_target() -> Unreadable:
    @perennial.task(
        f'rcd_hook{SURROGATE}',
        execution=perennial.Execution.SHARED,
        timeout=10 * SECOND,
        retry=perennial.Retry.none(),
        retention=WEEK,
    )
    async def hook(attempt: perennial.AsyncAttempt, ended: perennial.RunEndHookInput[int, int, object]) -> perennial.TaskResult[None]:
        _ = (attempt, ended)
        return perennial.Ok(None)

    workflow = _durable('rcd_hook_text', end_hooks=(perennial.EndHook.task(hook),))
    return Unreadable(
        perennial.Definitions(workflows=(workflow,)), perennial.CheckProblemCode.TEXT_NOT_UTF8, 'workflow rcd_hook_text version 1 end hook target name'
    )


def _schedule_target() -> Unreadable:
    schedule = perennial.Schedule(
        'rcd_schedule_text',
        target=_shared_task(f'rcd_scheduled{SURROGATE}'),
        input=Num(1),
        pattern=perennial.SchedulePattern.daily(hour=3, minute=0),
        timezone=ZoneInfo('UTC'),
        catch_up=1,
    )
    return Unreadable(
        perennial.Definitions(tasks=(ok_task,), schedules=perennial.ScheduleSet('test', (schedule,))), perennial.CheckProblemCode.TEXT_NOT_UTF8, 'schedule rcd_schedule_text schedule target name'
    )


class _SurrogateCodeError(perennial.Error, code=f'RCD_{SURROGATE}'):
    note: str


@perennial.task(
    'rcd_error_text',
    execution=perennial.Execution.SHARED,
    timeout=10 * SECOND,
    retry=perennial.Retry.none(),
    retention=WEEK,
)
async def _error_text_task(attempt: perennial.AsyncAttempt, value: Num) -> perennial.TaskResult[int, _SurrogateCodeError]:
    _ = attempt
    return perennial.Ok(value.n)


def _declared_error_code() -> Unreadable:
    return Unreadable(
        perennial.Definitions(tasks=(_error_text_task,)),
        perennial.CheckProblemCode.TEXT_NOT_UTF8,
        'task rcd_error_text error code text',
    )


def _retry_code_text() -> Unreadable:
    # SAFETY: `Retry.on` takes a code text from an untyped caller; the client sends it to the bridge as text.
    retry = perennial.Retry.fixed(max_attempts=2, delay=SECOND, on=(f'RCD_{SURROGATE}',))  # pyright: ignore[reportArgumentType]
    task = _shared_task('rcd_retry_text', retry=retry)
    return Unreadable(
        perennial.Definitions(tasks=(task,)), perennial.CheckProblemCode.TEXT_NOT_UTF8, 'task rcd_retry_text error code text'
    )


UNREADABLE_TEXTS: Final[list[Any]] = [
    pytest.param(_run_limit_name, id='run-limit-name'),
    pytest.param(_run_limit_key_field, id='run-limit-key-field'),
    pytest.param(_signal_name, id='signal-name'),
    pytest.param(_task_published_value, id='task-published-value'),
    pytest.param(_workflow_published_value, id='workflow-published-value'),
    pytest.param(_wait_target, id='wait-target'),
    pytest.param(_hook_target, id='hook-target'),
    pytest.param(_schedule_target, id='schedule-target'),
    pytest.param(_declared_error_code, id='declared-error-code'),
    pytest.param(_retry_code_text, id='retry-code-text'),
]


@pytest.mark.parametrize('declare', UNREADABLE_TEXTS)
def test_a_text_that_utf8_cannot_encode_is_one_problem_of_its_owner_at_check_and_create_not_a_raise(
    declare: Callable[[], Unreadable],
) -> None:
    unreadable = declare()
    checked, created = _check_and_create(unreadable.definitions)
    for problems in (checked, created):
        assert [(code, subject) for code, subject, _ in problems] == [(unreadable.code, unreadable.subject)]
        assert 'UTF-8 cannot encode' in problems[0][2]


# --- a negative deadline length reaches the check of the core -------------------------------------------------------


NEGATIVE: Final = timedelta(seconds=-5)


@perennial.task(
    'rcd_hook_task',
    execution=perennial.Execution.SHARED,
    timeout=10 * SECOND,
    retry=perennial.Retry.none(),
    retention=WEEK,
)
async def _hook_task(attempt: perennial.AsyncAttempt, ended: perennial.RunEndHookInput[int, int, object]) -> perennial.TaskResult[None]:
    _ = (attempt, ended)
    return perennial.Ok(None)


@pytest.mark.parametrize(
    ('reuse', 'counts_from'),
    [
        pytest.param(perennial.PlaceReuseDelay.from_take(timedelta(seconds=3)), 'TAKE', id='from-take'),
        pytest.param(perennial.PlaceReuseDelay.from_end(timedelta(seconds=3)), 'HOLDER_END', id='from-end'),
    ],
)
def test_a_reuse_delay_is_declared_with_the_point_from_which_it_counts(
    reuse: perennial.PlaceReuseDelay, counts_from: str
) -> None:
    """Each form of the delay reaches the core with its length and its start."""
    limit = perennial.RunLimit('rcd_gap', initial_max_open=1, when_full=perennial.WhenFull.WAIT, place_reuse_delay=reuse)
    (declared,) = _compiled(perennial.Definitions(tasks=(_shared_task('rcd_gap_task', run_limit=limit),)))['run_limits']
    assert (declared['place_reuse_delay_us'], declared['place_reuse_from']) == (3_000_000, counts_from)


def _negative_place_reuse() -> tuple[perennial.Definitions, str, str]:
    limit = perennial.RunLimit('rcd_reuse', initial_max_open=1, when_full=perennial.WhenFull.WAIT, place_reuse_delay=perennial.PlaceReuseDelay.from_end(NEGATIVE))
    return perennial.Definitions(tasks=(_shared_task('rcd_reuse_task', run_limit=limit),)), 'run limit rcd_reuse', 'place_reuse_delay'


def _negative_run_deadline() -> tuple[perennial.Definitions, str, str]:
    workflow = _durable('rcd_deadline', deadline=NEGATIVE)
    return perennial.Definitions(workflows=(workflow,)), 'workflow rcd_deadline version 1', 'run_deadline'


def _negative_hook_deadline() -> tuple[perennial.Definitions, str, str]:
    workflow = _durable('rcd_hook_deadline', end_hooks=(perennial.EndHook.task(_hook_task, start_within=NEGATIVE),))
    definitions = perennial.Definitions(tasks=(_hook_task,), workflows=(workflow,))
    return definitions, 'workflow rcd_hook_deadline version 1', 'hook rcd_hook_task deadline'


def _negative_schedule_deadline() -> tuple[perennial.Definitions, str, str]:
    schedule = perennial.Schedule(
        'rcd_schedule_deadline',
        target=ok_task,
        input=Num(1),
        pattern=perennial.SchedulePattern.daily(hour=3, minute=0),
        timezone=ZoneInfo('UTC'),
        catch_up=1,
        start_within=NEGATIVE,
    )
    return perennial.Definitions(tasks=(ok_task,), schedules=perennial.ScheduleSet('test', (schedule,))), 'schedule rcd_schedule_deadline', 'start_within'


@pytest.mark.parametrize(
    'declare',
    [
        pytest.param(_negative_place_reuse, id='run-limit-place-reuse'),
        pytest.param(_negative_run_deadline, id='workflow-run-deadline'),
        pytest.param(_negative_hook_deadline, id='end-hook-deadline'),
        pytest.param(_negative_schedule_deadline, id='schedule-deadline-after'),
    ],
)
def test_a_negative_deadline_length_is_one_duration_not_above_zero_at_check_and_create(
    declare: Callable[[], tuple[perennial.Definitions, str, str]],
) -> None:
    definitions, subject, field = declare()
    expected = [(perennial.CheckProblemCode.DURATION_NOT_ABOVE_ZERO, subject, f'`{field}` is -5000000; a duration is above zero')]
    checked, created = _check_and_create(definitions)
    assert checked == expected
    assert created == expected


# --- the schedule set -----------------------------------------------------------------------------------------------


@pytest.mark.parametrize('size', [0, 256])
def test_a_schedule_set_name_outside_its_bound_is_one_name_invalid(size: int) -> None:
    definitions = perennial.Definitions(schedules=perennial.ScheduleSet('s' * size, ()))
    for problems in _check_and_create(definitions):
        assert [code for code, _, _ in problems] == [perennial.CheckProblemCode.NAME_INVALID], problems
        assert f'has {size} bytes' in problems[0][2], problems


def test_definitions_with_no_schedule_set_are_not_an_empty_set() -> None:
    assert _compiled(perennial.Definitions())['schedule_set'] is None
    empty = _compiled(perennial.Definitions(schedules=perennial.ScheduleSet('billing', ())))['schedule_set']
    assert (empty['name'], empty['schedules']) == ('billing', [])
