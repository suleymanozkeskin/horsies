# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportUnknownLambdaType=false, reportPrivateUsage=false
"""The bounds and the defaults of the worker settings at `AsyncPerennial.create`, the text of the execution class of a
task and the child command in the compiled configuration, and the whole days of the cluster horizons."""

from __future__ import annotations

import sys
from datetime import timedelta
from collections.abc import Callable
from typing import Any

import pytest

import perennial
from perennial.core import compile as compile_mod
from perennial.core.settings import app_locator_of_the_worker_command
from perennial.core.worker import import_path
from tests.flow_support import ok_task

SECOND = timedelta(seconds=1)
MAX_RECYCLE_COUNT = 2_147_483_647
MAX_MEMORY_BYTES = 17_592_186_044_416


@perennial.task(
    'pt_blocking_shared',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(seconds=10),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(1),
)
def _blocking_shared(attempt: perennial.Attempt, value: int) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value)


@perennial.task(
    'pt_isolated',
    execution=perennial.Execution.ISOLATED,
    timeout=timedelta(seconds=10),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(1),
)
def _isolated(attempt: perennial.Attempt, value: int) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value)


_ASYNC_DEFINITIONS = perennial.Definitions(tasks=(ok_task,))
_THREAD_DEFINITIONS = perennial.Definitions(tasks=(_blocking_shared,))
_ISOLATED_DEFINITIONS = perennial.Definitions(tasks=(_isolated,))


def _isolated_processes(**kwargs: Any) -> perennial.Worker:
    return perennial.Worker('w', isolated=perennial.IsolatedProcesses(**kwargs))


def _async_processes(**kwargs: Any) -> perennial.Worker:
    kwargs.setdefault('count', 1)
    kwargs.setdefault('seats_per_process', 1)
    return perennial.Worker('w', shared_async=perennial.SharedAsyncProcesses(max_drain_time=5 * SECOND, **kwargs))


def _thread_processes(**kwargs: Any) -> perennial.Worker:
    kwargs.setdefault('count', 1)
    kwargs.setdefault('seats_per_process', 1)
    return perennial.Worker('w', shared_thread=perennial.SharedThreadProcesses(max_drain_time=5 * SECOND, **kwargs))


# One builder and one set of definitions for each kind of process: the worker must have a seat for the tasks.
_KINDS = [
    pytest.param(_isolated_processes, _ISOLATED_DEFINITIONS, 'isolated', id='isolated'),
    pytest.param(_async_processes, _ASYNC_DEFINITIONS, 'shared_async', id='shared_async'),
    pytest.param(_thread_processes, _THREAD_DEFINITIONS, 'shared_thread', id='shared_thread'),
]


def _isolated_kwargs(kwargs: dict[str, Any]) -> dict[str, Any]:  # SAFETY: the options of `perennial.Worker` are keyword arguments of different types; the cases override single options
    kwargs = dict(kwargs)
    kwargs.setdefault('count', 1)
    return kwargs


def _create(worker: perennial.Worker, definitions: perennial.Definitions) -> perennial.Ok[perennial.AsyncPerennial] | perennial.Err[perennial.InvalidConfig]:
    return perennial.AsyncPerennial.create(definitions, database=perennial.Database(url='postgresql://u@h/d'), worker=worker)


def _only_problem(created: perennial.Ok[perennial.AsyncPerennial] | perennial.Err[perennial.InvalidConfig]) -> tuple[perennial.CheckProblemCode, str, str]:
    assert isinstance(created, perennial.Err) and isinstance(created.error, perennial.InvalidConfig), created
    (problem,) = created.error.problems
    return problem.code, problem.subject.text, problem.detail


def _refused_setting(created: perennial.Ok[perennial.AsyncPerennial] | perennial.Err[perennial.InvalidConfig], setting: str, bound: str) -> None:
    code, subject, detail = _only_problem(created)
    assert code is perennial.CheckProblemCode.VALUE_OUT_OF_BOUND and subject == 'worker', (code, subject, detail)
    assert f'the worker setting `{setting}` is refused: it is outside {bound}' == detail, detail


# --- the number of recycle and the memory limit --------------------------------------------------------------------


@pytest.mark.parametrize(('build', 'definitions', 'kind'), _KINDS)
def test_a_recycle_count_of_one_and_of_the_largest_value_is_accepted_and_zero_and_one_more_are_refused(
    build: Callable[..., perennial.Worker], definitions: perennial.Definitions, kind: str
) -> None:
    for accepted in (1, 2, MAX_RECYCLE_COUNT):
        assert isinstance(_create(build(**_isolated_kwargs({'recycle_after_count': accepted})), definitions), perennial.Ok)
    for refused in (0, MAX_RECYCLE_COUNT + 1):
        created = _create(build(**_isolated_kwargs({'recycle_after_count': refused})), definitions)
        _refused_setting(created, f'{kind}.recycle_after_count', f'1..={MAX_RECYCLE_COUNT}')


@pytest.mark.parametrize(('build', 'definitions', 'kind'), _KINDS)
def test_a_memory_limit_of_one_byte_and_of_the_largest_value_is_accepted_and_zero_and_one_more_are_refused(
    build: Callable[..., perennial.Worker], definitions: perennial.Definitions, kind: str
) -> None:
    for accepted in (1, 512 * 1024 * 1024 + 1, MAX_MEMORY_BYTES):
        assert isinstance(
            _create(build(**_isolated_kwargs({'recycle_above_memory_bytes': accepted})), definitions), perennial.Ok
        )
    for refused in (0, MAX_MEMORY_BYTES + 1):
        created = _create(build(**_isolated_kwargs({'recycle_above_memory_bytes': refused})), definitions)
        _refused_setting(created, f'{kind}.recycle_above_memory_bytes', f'1..={MAX_MEMORY_BYTES}')


# --- the number of processes and of seats --------------------------------------------------------------------------


def test_a_count_of_isolated_processes_of_one_four_and_1024_is_accepted_and_zero_and_1025_are_refused() -> None:
    for accepted in (1, 4, 1024):
        assert isinstance(_create(_isolated_processes(count=accepted), _ISOLATED_DEFINITIONS), perennial.Ok), accepted
    for refused in (0, 1025):
        _refused_setting(_create(_isolated_processes(count=refused), _ISOLATED_DEFINITIONS), 'isolated.count', '1..=1024')


@pytest.mark.parametrize(
    ('build', 'definitions', 'kind', 'seat_limit'),
    [
        pytest.param(_async_processes, _ASYNC_DEFINITIONS, 'shared_async', 1000, id='shared_async'),
        pytest.param(_thread_processes, _THREAD_DEFINITIONS, 'shared_thread', 256, id='shared_thread'),
    ],
)
def test_the_count_and_the_seats_of_a_shared_process_are_accepted_at_their_bounds_and_refused_outside_them(
    build: Callable[..., perennial.Worker], definitions: perennial.Definitions, kind: str, seat_limit: int
) -> None:
    assert isinstance(_create(build(count=1024, seats_per_process=seat_limit), definitions), perennial.Ok)
    assert isinstance(_create(build(count=1, seats_per_process=1), definitions), perennial.Ok)
    for count in (0, 1025):
        _refused_setting(_create(build(count=count), definitions), f'{kind}.count', '1..=1024')
    for seats in (0, seat_limit + 1):
        _refused_setting(
            _create(build(seats_per_process=seats), definitions), f'{kind}.seats_per_process', f'1..={seat_limit}'
        )


@pytest.mark.parametrize(
    'constructor',
    [perennial.IsolatedProcesses, perennial.SharedAsyncProcesses, perennial.SharedThreadProcesses],
    ids=['isolated', 'shared_async', 'shared_thread'],
)
def test_the_count_of_the_processes_is_required(constructor: Callable[..., object]) -> None:
    with pytest.raises(TypeError, match='count'):
        constructor()


@pytest.mark.parametrize('constructor', [perennial.SharedAsyncProcesses, perennial.SharedThreadProcesses], ids=['shared_async', 'shared_thread'])
def test_the_seats_of_a_shared_process_are_required(constructor: Callable[..., object]) -> None:
    with pytest.raises(TypeError, match='seats_per_process'):
        constructor(count=1, max_drain_time=SECOND)


# --- queue priority ------------------------------------------------------------------------------------------------


def _queue_task(priority: int) -> perennial.AnyTask:
    @perennial.task(
        'pt_queue_priority',
        execution=perennial.Execution.SHARED,
        queue=perennial.Queue('pt_queue', priority=priority),
        timeout=timedelta(seconds=5),
        cancel_grace=timedelta(seconds=1),
        retry=perennial.Retry.none(),
        retention=perennial.Retention.days(1),
    )
    async def task(attempt: perennial.AsyncAttempt, value: int) -> perennial.TaskResult[int]:
        _ = attempt
        return perennial.Ok(value)

    return task


def _problem_pairs(created: perennial.Ok[perennial.AsyncPerennial] | perennial.Err[perennial.InvalidConfig]) -> list[tuple[perennial.CheckProblemCode, str]]:
    assert isinstance(created, perennial.Err) and isinstance(created.error, perennial.InvalidConfig), created
    return [(problem.code, problem.subject.text) for problem in created.error.problems]


def _producer_only(definitions: perennial.Definitions) -> perennial.Ok[perennial.AsyncPerennial] | perennial.Err[perennial.InvalidConfig]:
    return perennial.AsyncPerennial.create(definitions, database=perennial.Database(url='postgresql://u@h/d'))


def test_a_queue_priority_of_one_and_of_a_hundred_is_accepted() -> None:
    for accepted in (1, 50, 100):
        assert isinstance(_create(_async_processes(), perennial.Definitions(tasks=(_queue_task(accepted),))), perennial.Ok)


QUEUE_PRIORITY_BOUND = '1..=100'
"""The bound of a queue priority (spec `definitions.toml`: `Queue.priority` 1..100), as the check of the core writes it."""


@pytest.mark.parametrize('refused', [0, 101])
def test_a_queue_priority_outside_1_to_100_is_one_problem_of_the_queue_with_and_without_a_worker(refused: int) -> None:
    definitions = perennial.Definitions(tasks=(_queue_task(refused),))
    expected = [(perennial.CheckProblemCode.VALUE_OUT_OF_BOUND, 'queue pt_queue')]
    assert _problem_pairs(_producer_only(definitions)) == expected
    assert _problem_pairs(_create(_async_processes(), definitions)) == expected


@pytest.mark.parametrize('refused', [-1, 32_768, 70_000, 2**32, 2**63, 2**64, 2**70, -(2**70)])
def test_a_queue_priority_of_any_width_is_refused_once_as_the_queue_naming_the_priority_as_written_not_raised(
    refused: int,
) -> None:
    definitions = perennial.Definitions(tasks=(_queue_task(refused),))
    expected = [(perennial.CheckProblemCode.VALUE_OUT_OF_BOUND, 'queue pt_queue')]
    assert _problem_pairs(_producer_only(definitions)) == expected
    with_worker = _create(_async_processes(), definitions)
    assert _problem_pairs(with_worker) == expected
    assert isinstance(with_worker, perennial.Err)
    (problem,) = with_worker.error.problems
    assert problem.detail == f'`priority` is {refused}; the bound is {QUEUE_PRIORITY_BOUND}', problem.detail


# --- the largest cluster cap ---------------------------------------------------------------------------------------


def _with_cluster(cluster: perennial.Cluster) -> perennial.Definitions:
    return perennial.Definitions(tasks=_ASYNC_DEFINITIONS._tasks, cluster=cluster)


def test_a_cluster_cap_of_the_largest_value_is_accepted() -> None:
    worker = perennial.Worker(
        'w',
        shared_async=perennial.SharedAsyncProcesses(count=1, seats_per_process=1, max_drain_time=5 * SECOND),
    )
    assert isinstance(_create(worker, _with_cluster(perennial.Cluster(cluster_cap=perennial.Cap.at_most(2_147_483_647)))), perennial.Ok)


# --- the compiled configuration ------------------------------------------------------------------------------------


@perennial.task(
    'pt_async_shared',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(seconds=5),
    cancel_grace=timedelta(seconds=1),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(1),
)
async def _async_shared(attempt: perennial.AsyncAttempt, value: int) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value)


def test_each_execution_class_of_a_task_is_compiled_to_its_text() -> None:
    app_defs: Any
    app_defs = compile_mod.compile_app_definitions(
        perennial.Definitions(tasks=(_async_shared, _isolated, _blocking_shared))
    )
    assert {task['name']: task['execution_mode'] for task in app_defs['tasks']} == {
        'pt_async_shared': 'SHARED_ASYNC',
        'pt_isolated': 'ISOLATED',
        'pt_blocking_shared': 'SHARED_THREAD',
    }


def test_a_child_is_started_with_the_interpreter_of_the_parent_and_the_child_module_and_the_locator_of_the_app(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv('PERENNIAL_APP_LOCATOR', 'package.module:app')
    monkeypatch.setattr(sys, 'orig_argv', [sys.executable, '-X', 'dev', '-W', 'default', '-m', 'pytest'])
    # pytest adds the folders of the tests to `sys.path`; the children of a program that adds none start by the module name.
    monkeypatch.setattr(import_path, 'import_path_of_children', lambda _path, _known: import_path.PathOfTheInterpreter())
    launch = compile_mod._default_child_launch(perennial.ChildPreload.LIBRARY)
    assert launch == {
        'command': {
            'program': sys.executable,
            'args': ['-X', 'dev', '-W', 'default', '-m', 'perennial.core.worker.child_main', '--app', 'package.module:app'],
        },
        'preload': {
            'imports': 'LIBRARY',
            'command': {
                'program': sys.executable,
                'args': [
                    '-X', 'dev', '-W', 'default', '-m', 'perennial.core.worker.preload_main', 'locator', 'package.module:app',
                ],
            },
        },
        'log_level': 'INFO',
    }
    monkeypatch.delenv('PERENNIAL_APP_LOCATOR')
    # `perennial worker package.module:app` keeps the locator in its process: the child gets it on its command line too.
    with app_locator_of_the_worker_command('package.module:app'):
        assert compile_mod._default_child_launch(perennial.ChildPreload.LIBRARY) == launch
    # A command-text entry cannot be run again, so the child gets the locator program (`serve()` refuses this entry).
    monkeypatch.setattr(sys, 'orig_argv', [sys.executable, '-c', 'pass'])
    assert compile_mod._default_child_launch(perennial.ChildPreload.LIBRARY) == {
        'command': {'program': sys.executable, 'args': ['-m', 'perennial.core.worker.child_main']},
        'preload': None,
        'log_level': 'INFO',
    }


@pytest.mark.parametrize('child_preload', [perennial.ChildPreload.LIBRARY, perennial.ChildPreload.APP])
def test_the_child_launch_names_what_the_preload_process_imports(
    child_preload: perennial.ChildPreload, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv('PERENNIAL_APP_LOCATOR', 'package.module:app')
    preload = compile_mod._default_child_launch(child_preload)['preload']
    assert isinstance(preload, dict)
    assert preload['imports'] == child_preload.value


def test_the_child_launch_with_no_preload_has_no_preload_process(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv('PERENNIAL_APP_LOCATOR', 'package.module:app')
    no_preload = compile_mod._default_child_launch(perennial.ChildPreload.NO_PRELOAD)
    library = compile_mod._default_child_launch(perennial.ChildPreload.LIBRARY)
    assert no_preload == {**library, 'preload': None}


def _compiled_worker(worker: perennial.Worker, monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:  # SAFETY: the compiled worker settings are a plain dict of settings of different types
    monkeypatch.setenv('PERENNIAL_APP_LOCATOR', 'package.module:app')
    config = compile_mod.compile_client_config(
        database=perennial.Database(url='postgresql://u@h/d'),
        worker=worker,
        scheduler=None,
        app_databases=(),
        telemetry=perennial.Telemetry(),
        refuse_sends_and_starts=False,
    )
    return config['worker']  # pyright: ignore[reportReturnType]  # SAFETY: the compiled app config is a plain dict whose `worker` entry the type does not declare


def test_the_compiled_worker_holds_the_child_launch(monkeypatch: pytest.MonkeyPatch) -> None:
    compiled = _compiled_worker(_async_processes(), monkeypatch)
    assert compiled['launch'] == compile_mod._default_child_launch(perennial.ChildPreload.LIBRARY)
    assert compiled['launch']['command']['args'][-2:] == ['--app', 'package.module:app']


def test_a_process_class_with_no_recycle_setting_is_compiled_with_no_recycle_and_a_given_setting_as_it_is(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Decision of 0.9.0: there is no default recycle (the old default was 100 tasks); None means no limit
    # (`clients/python/bridge/src/parse_config.rs`: None gives `RecycleAfterCount::NoLimit`).
    worker = perennial.Worker(
        'w',
        isolated=perennial.IsolatedProcesses(count=1),
        shared_async=perennial.SharedAsyncProcesses(count=1, seats_per_process=2, max_drain_time=SECOND),
        shared_thread=perennial.SharedThreadProcesses(count=1, seats_per_process=2, max_drain_time=SECOND),
    )
    compiled = _compiled_worker(worker, monkeypatch)
    for kind in ('isolated', 'shared_async', 'shared_thread'):
        assert compiled[kind]['recycle_after_count'] is None, kind
        assert compiled[kind]['recycle_above_memory_bytes'] is None, kind
    set_worker = perennial.Worker(
        'w',
        isolated=perennial.IsolatedProcesses(count=1, recycle_after_count=100, recycle_above_memory_bytes=1024),
    )
    isolated = _compiled_worker(set_worker, monkeypatch)['isolated']
    assert (isolated['recycle_after_count'], isolated['recycle_above_memory_bytes']) == (100, 1024)


def test_a_horizon_of_the_cluster_is_compiled_to_its_days_and_a_part_of_a_day_is_kept_as_a_fraction() -> None:
    """The check of the core refuses a part of a day (`DURATION_NOT_WHOLE_DAYS`): the compile cuts nothing."""
    cluster = perennial.Cluster(
        worker_snapshots=timedelta(days=2),
        incident_records=timedelta(days=14, hours=18),
        repeat_records=timedelta(days=3, hours=12),
    )
    app_defs: Any
    app_defs = compile_mod.compile_app_definitions(_with_cluster(cluster))
    settings = app_defs['cluster_settings']
    assert (settings['worker_snapshot_days'], settings['incident_record_days'], settings['request_record_days']) == (2, 14.75, 3.5)
    below_a_day: Any
    below_a_day = compile_mod.compile_app_definitions(_with_cluster(perennial.Cluster(worker_snapshots=timedelta(hours=12))))
    assert below_a_day['cluster_settings']['worker_snapshot_days'] == 0.5
