# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportUnknownLambdaType=false
"""The checks of the app configuration at `AsyncPerennial.create` (no I/O): database urls, worker and cluster bounds,
child process counts, prefetch with a cluster cap, the scheduler and telemetry settings, and every problem of one
configuration in one `InvalidConfig`."""

from __future__ import annotations

import re
from datetime import timedelta
from collections.abc import Callable
from pathlib import Path
from typing import Any, TypedDict, cast

import pytest

import perennial
from perennial.core.client_checks.bounds import WIRE_COUNT_FIELDS
from tests.flow_support import Num, ok_task

DEFINITIONS = perennial.Definitions(tasks=(ok_task,))
URL = 'postgresql://user:secretpw@db.example/app'
SECONDS = timedelta(seconds=1)


def _shared_worker(**kwargs: Any) -> perennial.Worker:
    return perennial.Worker(
        'w',
        shared_async=perennial.SharedAsyncProcesses(count=1, seats_per_process=4, max_drain_time=5 * SECONDS),
        **kwargs,
    )


def _create(
    *,
    database: perennial.Database | None = None,
    worker: perennial.Worker | None = None,
    cluster: perennial.Cluster | None = None,
    **kwargs: Any,
) -> perennial.Ok[Any] | perennial.Err[perennial.InvalidConfig]:
    definitions = DEFINITIONS if cluster is None else perennial.Definitions(tasks=DEFINITIONS._tasks, cluster=cluster)  # pyright: ignore[reportPrivateUsage]  # SAFETY: the test pins a private name of the library; no public name exposes it
    return perennial.AsyncPerennial.create(
        definitions, database=database or perennial.Database(url=URL), worker=worker, **kwargs
    )


def _problems(created: perennial.Ok[perennial.AsyncPerennial] | perennial.Err[perennial.InvalidConfig]) -> list[tuple[perennial.CheckProblemCode, str, str]]:
    assert isinstance(created, perennial.Err), created
    assert isinstance(created.error, perennial.InvalidConfig), created
    return [(p.code, p.subject.text, p.detail) for p in created.error.problems]


def _only_problem(created: perennial.Ok[perennial.AsyncPerennial] | perennial.Err[perennial.InvalidConfig]) -> tuple[perennial.CheckProblemCode, str, str]:
    problems = _problems(created)
    assert len(problems) == 1, problems
    return problems[0]


# --- the database urls -------------------------------------------------------------------------------------------


@pytest.mark.parametrize('url', ['postgres://h/d', 'postgresql://h/d'])
def test_a_database_url_of_either_postgres_scheme_is_accepted(url: str) -> None:
    assert isinstance(_create(database=perennial.Database(url=url)), perennial.Ok)


@pytest.mark.parametrize(
    ('url', 'scheme'),
    [
        ('postgresql+psycopg://h/d', 'postgresql+psycopg'),
        ('postgresql+asyncpg://user:secretpw@h/d', 'postgresql+asyncpg'),
        ('mysql://h/d', 'mysql'),
        ('nonsense', '<no scheme>'),
        ('', '<no scheme>'),
    ],
)
def test_a_database_url_with_another_scheme_is_refused_naming_the_scheme_and_never_the_password(
    url: str, scheme: str
) -> None:
    code, subject, detail = _only_problem(_create(database=perennial.Database(url=url)))
    assert code is perennial.CheckProblemCode.DATABASE_URL_MALFORMED and subject == 'database'
    assert f'scheme "{scheme}"' in detail and 'postgresql://' in detail
    assert 'secretpw' not in detail


def test_a_session_url_that_is_the_database_url_is_refused_and_another_session_url_is_accepted() -> None:
    same = perennial.Database(url='postgresql://u@h/d', pooler_session_url='postgresql://u@h/d')
    other = perennial.Database(url='postgresql://u@h:1/d', pooler_session_url='postgresql://u@h:2/d')
    code, _, detail = _only_problem(_create(database=same))
    assert code is perennial.CheckProblemCode.POOLER_SESSION_URL_EQUALS_DATABASE_URL
    assert 'session_database' in detail
    assert isinstance(_create(database=other), perennial.Ok)


def test_a_session_url_with_another_scheme_is_refused_naming_the_session_database() -> None:
    database = perennial.Database(url='postgresql://u@h:1/d', pooler_session_url='mysql://x')
    code, _, detail = _only_problem(_create(database=database))
    assert code is perennial.CheckProblemCode.DATABASE_URL_MALFORMED
    assert 'session_database.url' in detail and 'mysql' in detail


def test_the_text_and_the_repr_of_a_database_hide_the_password() -> None:
    database = perennial.Database(url=URL, pooler_session_url='postgresql://user:otherpw@db.example:6432/app')
    assert 'secretpw' not in repr(database) and 'secretpw' not in str(database)
    assert 'otherpw' not in repr(database) and 'otherpw' not in str(database)


# --- the TCP user timeout -----------------------------------------------------------------------------------------

_TCP_MAXIMUM = timedelta(milliseconds=2_147_483_647)


def test_the_largest_tcp_user_timeout_is_accepted_and_one_millisecond_more_and_zero_are_refused_with_the_range() -> None:
    assert isinstance(_create(database=perennial.Database(url=URL, tcp_user_timeout=_TCP_MAXIMUM)), perennial.Ok)
    assert isinstance(_create(database=perennial.Database(url=URL, tcp_user_timeout=timedelta(milliseconds=1))), perennial.Ok)
    for refused in (timedelta(0), _TCP_MAXIMUM + timedelta(milliseconds=1)):
        code, subject, detail = _only_problem(_create(database=perennial.Database(url=URL, tcp_user_timeout=refused)))
        assert code is perennial.CheckProblemCode.VALUE_OUT_OF_BOUND and subject == 'database'
        assert 'tcp_user_timeout' in detail and 'from 1 to 2147483' in detail


# --- the bounds of a worker --------------------------------------------------------------------------------------

_WORKER_SETTING_BOUNDS = [
    pytest.param('claim_lease', timedelta(seconds=1), timedelta(hours=1), id='claim_lease'),
    pytest.param('beat_interval', timedelta(seconds=1), timedelta(minutes=1), id='beat_interval'),
    pytest.param('self_stop_after', timedelta(minutes=10), timedelta(hours=1), id='self_stop_after'),
    pytest.param('liveness_margin', timedelta(seconds=1), timedelta(minutes=10), id='liveness_margin'),
]


@pytest.mark.parametrize(('setting', 'least', 'greatest'), _WORKER_SETTING_BOUNDS)
def test_a_worker_setting_at_its_least_and_greatest_bound_is_accepted(
    setting: str, least: timedelta, greatest: timedelta
) -> None:
    for value in (least, greatest):
        assert isinstance(_create(worker=_shared_worker(**{setting: value})), perennial.Ok), (setting, value)


@pytest.mark.parametrize(
    ('setting', 'below', 'above'),
    [
        pytest.param('claim_lease', timedelta(milliseconds=999), timedelta(hours=1, seconds=1), id='claim_lease'),
        pytest.param('beat_interval', timedelta(microseconds=1), timedelta(minutes=2, seconds=1), id='beat_interval'),
        pytest.param('self_stop_after', timedelta(seconds=1), timedelta(hours=1, seconds=1), id='self_stop_after'),
        pytest.param('liveness_margin', timedelta(microseconds=1), timedelta(minutes=10, seconds=1), id='liveness_margin'),
    ],
)
def test_a_worker_setting_outside_its_bound_is_refused_naming_the_setting_and_its_bound(
    setting: str, below: timedelta, above: timedelta
) -> None:
    for value in (below, above):
        code, subject, detail = _only_problem(_create(worker=_shared_worker(**{setting: value})))
        assert code is perennial.CheckProblemCode.VALUE_OUT_OF_BOUND and subject == 'worker', (setting, value)
        assert f'`{setting}`' in detail and 'is outside' in detail, detail


@pytest.mark.parametrize('setting', ['claim_lease', 'beat_interval', 'self_stop_after', 'liveness_margin'])
def test_a_worker_setting_of_zero_length_is_one_duration_not_above_zero(setting: str) -> None:
    """Spec (`catalog.toml`): a length at or below zero is `DURATION_NOT_ABOVE_ZERO`, not a bound of the setting."""
    code, subject, detail = _only_problem(_create(worker=_shared_worker(**{setting: timedelta(0)})))
    assert (code, subject) == (perennial.CheckProblemCode.DURATION_NOT_ABOVE_ZERO, 'worker'), (setting, code)
    assert f'`{setting}`' in detail and 'not above zero' in detail, detail


def test_a_self_stop_that_is_not_above_the_beat_interval_is_refused_and_one_above_it_is_accepted() -> None:
    equal = _shared_worker(beat_interval=30 * SECONDS, self_stop_after=30 * SECONDS)
    above = _shared_worker(beat_interval=30 * SECONDS, self_stop_after=31 * SECONDS)
    code, subject, detail = _only_problem(_create(worker=equal))
    assert code is perennial.CheckProblemCode.SELF_STOP_NOT_ABOVE_BEAT_INTERVAL and subject == 'worker'
    assert 'self_stop_after' in detail and 'beat interval' in detail
    assert isinstance(_create(worker=above), perennial.Ok)


def test_a_prefetch_buffer_of_zero_four_and_the_largest_value_is_accepted_and_one_above_it_is_refused() -> None:
    for accepted in (0, 4, 2_147_483_647):
        assert isinstance(_create(worker=_shared_worker(prefetch_buffer=accepted)), perennial.Ok), accepted
    code, subject, detail = _only_problem(_create(worker=_shared_worker(prefetch_buffer=2_147_483_648)))
    assert code is perennial.CheckProblemCode.VALUE_OUT_OF_BOUND and subject == 'worker'
    assert '`prefetch_buffer`' in detail and '0..=2147483647' in detail


def test_a_cluster_cap_with_a_prefetch_buffer_is_refused_and_each_alone_is_accepted() -> None:
    cluster = perennial.Cluster(cluster_cap=perennial.Cap.at_most(5))
    code, subject, detail = _only_problem(_create(worker=_shared_worker(prefetch_buffer=4), cluster=cluster))
    assert code is perennial.CheckProblemCode.CLUSTER_CAP_WITH_PREFETCH and subject == 'worker'
    assert 'prefetch buffer' in detail and 'cluster cap' in detail
    assert isinstance(_create(worker=_shared_worker(), cluster=cluster), perennial.Ok)
    assert isinstance(_create(worker=_shared_worker(prefetch_buffer=4)), perennial.Ok)


def test_a_cluster_cap_of_one_is_accepted_and_a_cap_of_zero_is_one_problem_of_the_cluster_settings() -> None:
    assert isinstance(
        _create(worker=_shared_worker(), cluster=perennial.Cluster(cluster_cap=perennial.Cap.at_most(1))), perennial.Ok
    )
    # The cluster settings are part of the definitions: the check of the core refuses the cap once, and the worker
    # (which reads the checked cluster settings) is not built from a refused one.
    problems = _problems(_create(worker=_shared_worker(), cluster=perennial.Cluster(cluster_cap=perennial.Cap.at_most(0))))
    assert problems == [
        (perennial.CheckProblemCode.VALUE_OUT_OF_BOUND, 'cluster settings', '`cluster_cap` is 0; the bound is 1..=2147483647')
    ]


@pytest.mark.parametrize(
    ('setting', 'accepted', 'refused', 'bound'),
    [
        pytest.param('stored_value_limit_bytes', (1024, 256 * 1024 * 1024), (1023, 256 * 1024 * 1024 + 1), '1024..=268435456', id='stored_value_limit'),
        pytest.param('batches_at_once', (0, 10_000), (10_001,), '0..=10000', id='batches_at_once'),
    ],
)
def test_a_number_of_the_cluster_settings_at_its_bounds_is_accepted_and_outside_them_is_refused_with_the_bound(
    setting: str, accepted: tuple[int, ...], refused: tuple[int, ...], bound: str
) -> None:
    def cluster_with(value: int) -> perennial.Cluster:
        return perennial.Cluster(**{setting: value})  # pyright: ignore[reportArgumentType]  # SAFETY: `setting` names the cluster setting of the case; the checker cannot match a dict of keyword arguments to the parameters of `Cluster`

    for value in accepted:
        assert isinstance(_create(worker=_shared_worker(), cluster=cluster_with(value)), perennial.Ok)
    for value in refused:
        problems = _problems(_create(worker=_shared_worker(), cluster=cluster_with(value)))
        assert any(bound in detail and subject == 'cluster settings' for _, subject, detail in problems), problems


def test_the_record_days_of_the_cluster_are_whole_days_from_one_to_1825() -> None:
    """Spec: `repeat_records` is whole days, 1 to 1,825; each cause has its code (`catalog.toml`)."""
    for days in (1, 1825):
        cluster = perennial.Cluster(repeat_records=timedelta(days=days))
        assert isinstance(_create(worker=_shared_worker(), cluster=cluster), perennial.Ok), days
    refused = [
        (timedelta(0), perennial.CheckProblemCode.DURATION_NOT_ABOVE_ZERO, '`request_record_days` is 0; a duration is above zero'),
        (
            timedelta(days=1826),
            perennial.CheckProblemCode.VALUE_OUT_OF_BOUND,
            '`request_record_days` is 1826; the bound is 1..=1825',
        ),
        (
            timedelta(days=1, hours=12),
            perennial.CheckProblemCode.DURATION_NOT_WHOLE_DAYS,
            '`request_record_days` is 1.5; a duration is a whole number of days',
        ),
    ]
    for window, code, detail in refused:
        created = _create(worker=_shared_worker(), cluster=perennial.Cluster(repeat_records=window))
        assert isinstance(created, perennial.Err) and isinstance(created.error, perennial.InvalidConfig), created
        problems = [(problem.code, problem.subject.text, problem.detail) for problem in created.error.problems]
        assert problems == [(code, 'cluster settings', detail)], problems


# --- child process counts ----------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ('make', 'setting', 'bound', 'accepted', 'refused'),
    [
        pytest.param(
            lambda n: perennial.Worker('w', isolated=perennial.IsolatedProcesses(count=n)),
            'isolated.count', '1..=1024', (1, 1024), (0, 1025), id='isolated-count',
        ),
        pytest.param(
            lambda n: _shared_worker_with(seats=n),
            'shared_async.seats_per_process', '1..=1000', (1, 1000), (0, 1001), id='shared-async-seats',
        ),
        pytest.param(
            lambda n: perennial.Worker(
                'w',
                shared_thread=perennial.SharedThreadProcesses(count=1, seats_per_process=n, max_drain_time=5 * SECONDS),
            ),
            'shared_thread.seats_per_process', '1..=256', (1, 256), (0, 257), id='shared-thread-seats',
        ),
    ],
)
def test_a_child_process_count_or_seat_count_at_its_bounds_is_accepted_and_outside_them_is_refused_with_the_bound(
    make: Callable[[int], perennial.Worker], setting: str, bound: str, accepted: tuple[int, ...], refused: tuple[int, ...]
) -> None:
    definitions = _definitions_for(setting)
    for value in accepted:
        created = perennial.AsyncPerennial.create(definitions, database=perennial.Database(url=URL), worker=make(value))
        assert isinstance(created, perennial.Ok), (setting, value, created)
    for value in refused:
        created = perennial.AsyncPerennial.create(definitions, database=perennial.Database(url=URL), worker=make(value))
        problems = _problems(created)
        assert any(f'`{setting}`' in detail and bound in detail for _, _, detail in problems), problems


def _shared_worker_with(*, seats: int) -> perennial.Worker:
    return perennial.Worker(
        'w',
        shared_async=perennial.SharedAsyncProcesses(count=1, seats_per_process=seats, max_drain_time=5 * SECONDS),
    )


def _definitions_for(setting: str) -> perennial.Definitions:
    """Definitions that the worker of the setting can serve, so that only the bound is in question."""
    if setting.startswith('shared_thread'):
        return perennial.Definitions(tasks=(_blocking_task,))
    if setting.startswith('isolated'):
        return perennial.Definitions(tasks=(_isolated_task,))
    return DEFINITIONS


@perennial.task(
    'pu_blocking',
    execution=perennial.Execution.SHARED,
    timeout=5 * SECONDS,
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(7),
)
def _blocking_task(attempt: perennial.Attempt, value: Num) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value.n)


@perennial.task(
    'pu_isolated',
    execution=perennial.Execution.ISOLATED,
    timeout=5 * SECONDS,
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(7),
)
def _isolated_task(attempt: perennial.Attempt, value: Num) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value.n)


def test_a_worker_with_no_child_process_group_is_refused_with_both_the_no_child_and_the_no_seat_problem() -> None:
    problems = _problems(_create(worker=perennial.Worker('w')))
    assert {code for code, _, _ in problems} == {
        perennial.CheckProblemCode.WORKER_HAS_NO_CHILD_PROCESSES,
        perennial.CheckProblemCode.WORKER_HAS_NO_SEAT_FOR_TASK_MODE,
    }


# --- every problem of one configuration in one answer -------------------------------------------------------------


def test_several_independent_problems_of_one_worker_are_one_invalid_config_that_lists_each() -> None:
    worker = _shared_worker(
        claim_lease=timedelta(0),
        beat_interval=timedelta(seconds=30),
        self_stop_after=timedelta(seconds=30),
        prefetch_buffer=2_147_483_648,
    )
    created = _create(worker=worker)
    problems = _problems(created)
    codes = [code for code, _, _ in problems]
    assert codes.count(perennial.CheckProblemCode.DURATION_NOT_ABOVE_ZERO) == 1
    assert codes.count(perennial.CheckProblemCode.VALUE_OUT_OF_BOUND) == 1
    assert codes.count(perennial.CheckProblemCode.SELF_STOP_NOT_ABOVE_BEAT_INTERVAL) == 1


def test_independent_problems_of_the_database_and_of_the_worker_are_listed_in_one_invalid_config() -> None:
    created = _create(
        database=perennial.Database(url='mysql://h/d'), worker=_shared_worker(claim_lease=timedelta(0))
    )
    codes = {code for code, _, _ in _problems(created)}
    assert codes == {perennial.CheckProblemCode.DATABASE_URL_MALFORMED, perennial.CheckProblemCode.DURATION_NOT_ABOVE_ZERO}


def test_one_problem_is_one_invalid_config_with_one_problem() -> None:
    created = _create(worker=_shared_worker(claim_lease=timedelta(0)))
    assert len(_problems(created)) == 1


def test_a_wait_of_zero_for_a_connection_is_refused_with_duration_not_above_zero() -> None:
    created = _create(database=perennial.Database(url=URL, acquire_timeout=timedelta(0)))
    assert [(code, subject) for code, subject, _detail in _problems(created)] == [
        (perennial.CheckProblemCode.DURATION_NOT_ABOVE_ZERO, 'database')
    ]


# --- the settings that create must refuse and does not -----------------------------------------------------------


@pytest.mark.parametrize(
    'make',
    [
        pytest.param(lambda: {'database': perennial.Database(url=URL, pool_size=-1)}, id='pool_size-1'),
        pytest.param(
            lambda: {'database': perennial.Database(url=URL, acquire_timeout=timedelta(seconds=-1))}, id='acquire_timeout-1s'
        ),
        pytest.param(
            lambda: {'database': perennial.Database(url=URL, recycle_after=timedelta(seconds=-1))}, id='recycle_after-1s'
        ),
        pytest.param(
            lambda: {'database': perennial.Database(url=URL, tcp_user_timeout=timedelta(milliseconds=-1))},
            id='tcp_user_timeout-1ms',
        ),
        pytest.param(lambda: {'worker': _shared_worker(prefetch_buffer=-1)}, id='prefetch_buffer-1'),
        pytest.param(
            lambda: {'worker': _shared_worker(), 'cluster': perennial.Cluster(lock_entries_for_other_apps=-1)}, id='lock_entries-1'
        ),
    ],
)
def test_a_negative_setting_is_refused_as_an_invalid_config_and_create_does_not_raise(make: Callable[[], dict[str, Any]]) -> None:  # SAFETY: `make` gives the keyword arguments of `create` for the case: a database or a worker, which are different types
    created = _create(**make())
    assert isinstance(created, perennial.Err) and isinstance(created.error, perennial.InvalidConfig), created


def test_a_negative_worker_length_is_duration_not_above_zero_not_a_bound() -> None:
    created = _create(worker=_shared_worker(beat_interval=timedelta(seconds=-1)))
    code, _, detail = _only_problem(created)
    assert code is perennial.CheckProblemCode.DURATION_NOT_ABOVE_ZERO
    assert 'beat_interval_us' in detail and 'above zero' in detail


def test_an_app_database_listed_twice_is_app_database_name_repeated() -> None:
    database = perennial.AppDatabase('ledger', url='postgresql://u@h/ledger', relay_wake=perennial.RelayWake.listen_on_database_url())
    created = perennial.AsyncPerennial.create(
        DEFINITIONS,
        database=perennial.Database(url=URL),
        app_databases=(database, database),
    )
    code, subject, detail = _only_problem(created)
    assert code is perennial.CheckProblemCode.APP_DATABASE_NAME_REPEATED
    assert subject == 'config app_databases.ledger' and 'ledger' in detail


@pytest.mark.parametrize('priority', [0, 101, -1])
def test_a_queue_priority_outside_1_to_100_is_refused_at_create(priority: int) -> None:
    @perennial.task(
        'pu_priority',
        execution=perennial.Execution.SHARED,
        timeout=5 * SECONDS,
        cancel_grace=SECONDS,
        retry=perennial.Retry.none(),
        retention=perennial.Retention.days(7),
        queue=perennial.Queue('pu_q', priority=priority),
    )
    async def pu_priority(attempt: perennial.AsyncAttempt, value: Num) -> perennial.TaskResult[int]:
        _ = attempt
        return perennial.Ok(value.n)

    created = perennial.AsyncPerennial.create(
        perennial.Definitions(tasks=(pu_priority,)), database=perennial.Database(url=URL)
    )
    assert isinstance(created, perennial.Err) and isinstance(created.error, perennial.InvalidConfig), created


@pytest.mark.parametrize(
    'arguments',
    [
        pytest.param({'timeout': timedelta(0)}, id='timeout-0'),
        pytest.param({'timeout': timedelta(milliseconds=999)}, id='timeout-below-1s'),
        pytest.param({'timeout': timedelta(days=50)}, id='timeout-above-49.7-days'),
        pytest.param({'cancel_grace': timedelta(0)}, id='cancel-grace-0'),
    ],
)
def test_a_shared_task_timeout_outside_1_second_to_49_days_or_a_cancel_grace_of_zero_is_refused_at_create(
    arguments: dict[str, timedelta],
) -> None:
    options: dict[str, Any] = {'timeout': 5 * SECONDS, 'cancel_grace': SECONDS, **arguments}  # SAFETY: the options of the task are keyword arguments of different types; the cases override single options

    @perennial.task(
        'pu_timeout',
        execution=perennial.Execution.SHARED,
        retry=perennial.Retry.none(),
        retention=perennial.Retention.days(7),
        **options,
    )
    async def pu_timeout(attempt: perennial.AsyncAttempt, value: Num) -> perennial.TaskResult[int]:
        _ = attempt
        return perennial.Ok(value.n)

    created = perennial.AsyncPerennial.create(
        perennial.Definitions(tasks=(pu_timeout,)), database=perennial.Database(url=URL)
    )
    assert isinstance(created, perennial.Err) and isinstance(created.error, perennial.InvalidConfig), created


@pytest.mark.parametrize(
    ('interval', 'code'),
    [
        pytest.param(timedelta(0), perennial.CheckProblemCode.DURATION_NOT_ABOVE_ZERO, id='0s'),
        pytest.param(timedelta(seconds=-1), perennial.CheckProblemCode.DURATION_NOT_ABOVE_ZERO, id='negative'),
        pytest.param(timedelta(milliseconds=500), perennial.CheckProblemCode.DURATION_NOT_WHOLE_SECONDS, id='500ms'),
        pytest.param(timedelta(seconds=61), perennial.CheckProblemCode.VALUE_OUT_OF_BOUND, id='61s'),
    ],
)
def test_a_scheduler_check_interval_outside_1_to_60_whole_seconds_is_refused_at_create(
    interval: timedelta, code: perennial.CheckProblemCode
) -> None:
    created = _create(scheduler=perennial.Scheduler(check_interval=interval))
    problem_code, _, _ = _only_problem(created)
    assert problem_code is code


def test_a_negative_scheduler_check_interval_is_one_duration_not_above_zero() -> None:
    created = _create(scheduler=perennial.Scheduler(check_interval=timedelta(seconds=-1)))
    assert _problems(created) == [
        (
            perennial.CheckProblemCode.DURATION_NOT_ABOVE_ZERO,
            'config scheduler.check_interval',
            'check_interval is -1 day, 23:59:59; a duration is above zero',
        )
    ]


def test_a_scheduler_check_interval_of_one_and_of_sixty_seconds_is_accepted() -> None:
    for seconds in (1, 60):
        assert isinstance(_create(scheduler=perennial.Scheduler(check_interval=seconds * SECONDS)), perennial.Ok)


@pytest.mark.parametrize(
    'endpoint',
    [
        perennial.MetricsEndpoint(port=1),
        perennial.MetricsEndpoint(port=65535, host='0.0.0.0'),
        perennial.MetricsEndpoint(port=9100, host='h' * 253),
    ],
    ids=['smallest_port', 'largest_port', 'longest_host'],
)
def test_a_metrics_endpoint_inside_its_bounds_is_accepted(endpoint: perennial.MetricsEndpoint) -> None:
    assert isinstance(_create(telemetry=perennial.Telemetry(metrics=endpoint)), perennial.Ok)


@pytest.mark.parametrize(
    ('endpoint', 'code', 'subject', 'detail'),
    [
        (
            perennial.MetricsEndpoint(port=0),
            perennial.CheckProblemCode.VALUE_OUT_OF_BOUND,
            'config telemetry.metrics.port',
            'port is 0; it is 1 to 65535',
        ),
        (
            perennial.MetricsEndpoint(port=65536),
            perennial.CheckProblemCode.VALUE_OUT_OF_BOUND,
            'config telemetry.metrics.port',
            'port is 65536; it is 1 to 65535',
        ),
        (
            perennial.MetricsEndpoint(port=9100, host=''),
            perennial.CheckProblemCode.VALUE_OUT_OF_BOUND,
            'config telemetry.metrics.host',
            'host is 0 bytes; it is 1 to 253 bytes',
        ),
        (
            perennial.MetricsEndpoint(port=9100, host='h' * 254),
            perennial.CheckProblemCode.VALUE_OUT_OF_BOUND,
            'config telemetry.metrics.host',
            'host is 254 bytes; it is 1 to 253 bytes',
        ),
        (
            perennial.MetricsEndpoint(port=9100, host='\ud800'),
            perennial.CheckProblemCode.TEXT_NOT_UTF8,
            'config telemetry.metrics.host',
            'telemetry.metrics.host has a lone surrogate that UTF-8 cannot encode',
        ),
    ],
    ids=['port_zero', 'port_above_the_tcp_ports', 'empty_host', 'host_too_long', 'host_not_utf8'],
)
def test_a_metrics_endpoint_outside_its_bounds_is_refused_with_its_field(
    endpoint: perennial.MetricsEndpoint, code: perennial.CheckProblemCode, subject: str, detail: str
) -> None:
    assert _problems(_create(telemetry=perennial.Telemetry(metrics=endpoint))) == [(code, subject, detail)]


# --- the name of a queue ----------------------------------------------------------------------------------------


def _create_with_queue(name: str) -> perennial.Ok[perennial.AsyncPerennial] | perennial.Err[perennial.InvalidConfig]:
    @perennial.task(
        'pu_queue_name',
        execution=perennial.Execution.SHARED,
        timeout=5 * SECONDS,
        cancel_grace=SECONDS,
        retry=perennial.Retry.none(),
        retention=perennial.Retention.days(7),
        queue=perennial.Queue(name, priority=3),
    )
    async def pu_queue_name(attempt: perennial.AsyncAttempt, value: Num) -> perennial.TaskResult[int]:
        _ = attempt
        return perennial.Ok(value.n)

    return perennial.AsyncPerennial.create(
        perennial.Definitions(tasks=(pu_queue_name,)), database=perennial.Database(url=URL)
    )


@pytest.mark.parametrize('name', ['x', 'x' * 255, 'é' * 127, 'priority', 'a-b'])
def test_a_queue_name_of_1_to_255_bytes_is_accepted_and_the_bytes_are_counted_not_the_characters(name: str) -> None:
    assert isinstance(_create_with_queue(name), perennial.Ok)


@pytest.mark.parametrize(
    ('name', 'size'),
    [pytest.param('', 0, id='empty'), pytest.param('x' * 256, 256, id='256-bytes'), pytest.param('é' * 128, 256, id='128-two-byte-characters')],
)
def test_a_queue_name_outside_1_to_255_bytes_is_refused_naming_the_byte_count(name: str, size: int) -> None:
    problems = _problems(_create_with_queue(name))
    assert problems[0][0] is perennial.CheckProblemCode.NAME_INVALID
    assert f'a name is 1 to 255 bytes; the name `{name}` has {size} bytes' in problems[0][2]


def _worker_named(name: str) -> perennial.Worker:
    return perennial.Worker(name, shared_async=perennial.SharedAsyncProcesses(count=1, seats_per_process=1, max_drain_time=SECONDS))


@pytest.mark.parametrize(
    ('name', 'code'),
    [
        pytest.param('', perennial.CheckProblemCode.NAME_INVALID, id='empty'),
        pytest.param('w' * 256, perennial.CheckProblemCode.NAME_INVALID, id='256-bytes'),
        pytest.param('my\nworker', perennial.CheckProblemCode.NAME_TEXT_INVALID, id='a-line-feed'),
        pytest.param('orders\x85', perennial.CheckProblemCode.NAME_TEXT_INVALID, id='a-control-character-above-ascii'),
    ],
)
def test_a_refused_worker_name_has_the_code_of_its_length_or_of_its_characters(
    name: str, code: perennial.CheckProblemCode
) -> None:
    found, subject, detail = _only_problem(_create(worker=_worker_named(name)))
    assert (found, subject) == (code, 'worker')
    assert 'a worker name is 1 to 255 bytes with no control character' in detail


@pytest.mark.parametrize('name', ['my worker', '-orders', 'wörker', 'w' * 255], ids=['a-space', 'a-first-hyphen', 'an-umlaut', '255-bytes'])
def test_a_worker_name_is_a_free_text(name: str) -> None:
    assert isinstance(_create(worker=_worker_named(name)), perennial.Ok)


def test_a_queue_name_with_a_lone_surrogate_is_refused_as_text_not_utf8() -> None:
    created = _create_with_queue('\ud800')
    code, subject, detail = _only_problem(created)
    assert code is perennial.CheckProblemCode.TEXT_NOT_UTF8
    assert subject == 'queue name' and 'lone surrogate' in detail


def test_an_otlp_trace_endpoint_that_the_bridge_refuses_is_an_invalid_config_not_a_raise() -> None:
    for value in ('', 'x' * 2049):
        created = _create(telemetry=perennial.Telemetry(otlp_trace_endpoint=value))
        problems = _problems(created)
        assert any(
            code is perennial.CheckProblemCode.VALUE_OUT_OF_BOUND and subject == 'config telemetry.otlp_trace'
            for code, subject, _ in problems
        ), problems
    assert isinstance(_create(telemetry=perennial.Telemetry(otlp_trace_endpoint='http://127.0.0.1:4318')), perennial.Ok)


@pytest.mark.parametrize('schema', ['', 'x' * 64, 'a\x00b'])
def test_an_app_database_schema_that_the_bridge_refuses_is_an_invalid_config_not_a_raise(schema: str) -> None:
    entry = perennial.AppDatabase(
        'ledger', url='postgresql://u@h/ledger', relay_wake=perennial.RelayWake.listen_on_database_url(), schema=schema
    )
    problems = _problems(_create(app_databases=(entry,)))
    assert any(
        code is perennial.CheckProblemCode.VALUE_OUT_OF_BOUND and subject == 'config app_databases.ledger.schema'
        for code, subject, _ in problems
    ), problems


def test_a_relay_poll_interval_below_100_ms_is_an_invalid_config_not_a_raise() -> None:
    entry = perennial.AppDatabase(
        'ledger',
        url='postgresql://u@h/ledger',
        relay_wake=perennial.RelayWake.poll(timedelta(milliseconds=99)),
    )
    problems = _problems(_create(app_databases=(entry,)))
    assert any(
        code is perennial.CheckProblemCode.VALUE_OUT_OF_BOUND
        and subject == 'config app_databases.ledger.relay_wake.every_micros'
        for code, subject, _ in problems
    ), problems


@pytest.mark.parametrize('priority', [32_768, -32_769])
def test_a_queue_priority_outside_the_signed_16_bit_wire_range_is_an_invalid_config_not_a_raise(priority: int) -> None:
    @perennial.task(
        'pu_priority_wire',
        execution=perennial.Execution.SHARED,
        timeout=5 * SECONDS,
        cancel_grace=SECONDS,
        retry=perennial.Retry.none(),
        retention=perennial.Retention.days(7),
        queue=perennial.Queue('pu_q', priority=priority),
    )
    async def pu_priority_wire(attempt: perennial.AsyncAttempt, value: Num) -> perennial.TaskResult[int]:
        _ = attempt
        return perennial.Ok(value.n)

    created = perennial.AsyncPerennial.create(
        perennial.Definitions(tasks=(pu_priority_wire,)), database=perennial.Database(url=URL)
    )
    assert isinstance(created, perennial.Err) and isinstance(created.error, perennial.InvalidConfig), created


# --- the values of the settings that the bridge cannot read ------------------------------------------------------

ABOVE_32_BITS = 2**32
LONE_SURROGATE = 'a\ud800b'


class Settings(TypedDict, total=False):
    database: perennial.Database
    worker: perennial.Worker
    app_databases: tuple[perennial.AppDatabase, ...]
    telemetry: perennial.Telemetry


def _create_with(settings: Settings) -> perennial.Ok[perennial.AsyncPerennial] | perennial.Err[perennial.InvalidConfig]:
    return perennial.AsyncPerennial.create(
        perennial.Definitions(),
        database=settings.get('database', perennial.Database(url=URL)),
        worker=settings.get('worker'),
        app_databases=settings.get('app_databases', ()),
        telemetry=settings.get('telemetry', perennial.Telemetry()),
    )


def _isolated(
    *, count: int = 1, recycle_after_count: int | None = None, prefetch_buffer: int | None = None,
    workflows: perennial.WorkflowPolicy | None = None,
) -> Settings:
    group = perennial.IsolatedProcesses(count=count, recycle_after_count=recycle_after_count)
    return {'worker': perennial.Worker('w', isolated=group, prefetch_buffer=prefetch_buffer, workflows=workflows)}


def _shared_async(
    *, count: int = 1, seats_per_process: int = 1, database_step_connections: int = 0,
    recycle_after_count: int | None = None,
) -> Settings:
    group = perennial.SharedAsyncProcesses(
        count=count,
        seats_per_process=seats_per_process,
        max_drain_time=SECONDS,
        database_step_connections=database_step_connections,
        recycle_after_count=recycle_after_count,
    )
    return {'worker': perennial.Worker('w', shared_async=group)}


def _shared_thread(
    *, count: int = 1, seats_per_process: int = 1, database_step_connections: int = 0,
    recycle_after_count: int | None = None,
) -> Settings:
    group = perennial.SharedThreadProcesses(
        count=count,
        seats_per_process=seats_per_process,
        max_drain_time=SECONDS,
        database_step_connections=database_step_connections,
        recycle_after_count=recycle_after_count,
    )
    return {'worker': perennial.Worker('w', shared_thread=group)}


LISTEN = perennial.RelayWake.listen_on_database_url()


def _app_database(
    *, name: str = 'ledger', url: str = URL, relay_wake: perennial.RelayWake = LISTEN, schema: str = 'public'
) -> Settings:
    return {'app_databases': (perennial.AppDatabase(name, url=url, relay_wake=relay_wake, schema=schema),)}


UNREADABLE_COUNTS: dict[str, Settings] = {
    'database.pool_size': {'database': perennial.Database(url=URL, pool_size=ABOVE_32_BITS)},
    'worker.isolated.count': _isolated(count=ABOVE_32_BITS),
    'worker.isolated.recycle_after_count': _isolated(recycle_after_count=ABOVE_32_BITS),
    'worker.shared_async.count': _shared_async(count=ABOVE_32_BITS),
    'worker.shared_async.seats_per_process': _shared_async(seats_per_process=ABOVE_32_BITS),
    'worker.shared_async.database_step_connections': _shared_async(database_step_connections=ABOVE_32_BITS),
    'worker.shared_async.recycle_after_count': _shared_async(recycle_after_count=ABOVE_32_BITS),
    'worker.shared_thread.count': _shared_thread(count=ABOVE_32_BITS),
    'worker.shared_thread.seats_per_process': _shared_thread(seats_per_process=ABOVE_32_BITS),
    'worker.shared_thread.database_step_connections': _shared_thread(database_step_connections=ABOVE_32_BITS),
    'worker.shared_thread.recycle_after_count': _shared_thread(recycle_after_count=ABOVE_32_BITS),
    'worker.workflows.wake_up_crash_limit': _isolated(
        workflows=perennial.WorkflowPolicy(wake_up_crash_limit=ABOVE_32_BITS)
    ),
    'worker.prefetch_buffer': _isolated(prefetch_buffer=ABOVE_32_BITS),
}


@pytest.mark.parametrize('path', UNREADABLE_COUNTS)
def test_a_count_above_32_bits_is_a_problem_of_its_setting_and_not_a_raise(path: str) -> None:
    code, subject, detail = _only_problem(_create_with(UNREADABLE_COUNTS[path]))
    assert (code, subject) == (perennial.CheckProblemCode.VALUE_OUT_OF_BOUND, f'config {path}')
    assert detail == f'{path} is 4294967296; it is 0 to 4294967295'


def test_the_counts_of_the_settings_are_the_numbers_that_the_bridge_reads_with_32_bits() -> None:
    source = (Path(__file__).parents[2] / 'bridge' / 'src' / 'parse_config.rs').read_text(encoding='utf-8')
    read_with_32_bits = set(re.findall(r'(?:req|opt)_u32\(&?\w+, "(\w+)"\)', source))
    # A line and a column are no settings; a port has a smaller bound of its own.
    assert read_with_32_bits - {'line', 'column', 'port'} == WIRE_COUNT_FIELDS
    assert {path.rsplit('.', 1)[-1] for path in UNREADABLE_COUNTS} == WIRE_COUNT_FIELDS


UNREADABLE_TEXTS: dict[str, tuple[perennial.CheckProblemCode, Settings]] = {
    'database.url': (
        perennial.CheckProblemCode.DATABASE_URL_MALFORMED,
        {'database': perennial.Database(url=LONE_SURROGATE)},
    ),
    'database.pooler_session_url': (
        perennial.CheckProblemCode.DATABASE_URL_MALFORMED,
        {'database': perennial.Database(url=URL, pooler_session_url=LONE_SURROGATE)},
    ),
    'app_databases.ledger.url': (
        perennial.CheckProblemCode.DATABASE_URL_MALFORMED,
        _app_database(url=LONE_SURROGATE),
    ),
    'app_databases.ledger.relay_wake.session_url': (
        perennial.CheckProblemCode.DATABASE_URL_MALFORMED,
        _app_database(relay_wake=perennial.RelayWake.listen_on_session_url(LONE_SURROGATE)),
    ),
    'app_databases.ledger.schema': (
        perennial.CheckProblemCode.TEXT_NOT_UTF8,
        _app_database(schema=LONE_SURROGATE),
    ),
    'app_databases.a\\ud800b': (perennial.CheckProblemCode.TEXT_NOT_UTF8, _app_database(name=LONE_SURROGATE)),
    'worker.name': (
        perennial.CheckProblemCode.TEXT_NOT_UTF8,
        {'worker': perennial.Worker(LONE_SURROGATE, isolated=perennial.IsolatedProcesses(count=1))},
    ),
    'telemetry.otlp_trace': (
        perennial.CheckProblemCode.TEXT_NOT_UTF8,
        {'telemetry': perennial.Telemetry(otlp_trace_endpoint=LONE_SURROGATE)},
    ),
}


@pytest.mark.parametrize('path', UNREADABLE_TEXTS)
def test_a_setting_text_that_utf_8_cannot_encode_is_a_problem_of_its_setting_and_not_a_raise(path: str) -> None:
    expected, settings = UNREADABLE_TEXTS[path]
    code, subject, detail = _only_problem(_create_with(settings))
    assert (code, subject) == (expected, f'config {path}')
    assert 'UTF-8 cannot encode' in detail
    assert (subject + detail).encode('utf-8')


def test_a_parent_cpu_outside_its_enum_is_a_problem_of_its_setting_and_not_a_raise() -> None:
    # SAFETY: an untyped caller can pass a text in the place of the enum member; the test does the same.
    given = cast('perennial.ParentCpu', 'ONE_CORE')
    worker = perennial.Worker('w', isolated=perennial.IsolatedProcesses(count=1), parent_cpu=given)
    assert _only_problem(_create_with({'worker': worker})) == (
        perennial.CheckProblemCode.VALUE_OUT_OF_BOUND,
        'config worker.parent_cpu',
        "parent_cpu is 'ONE_CORE'; it is one of SHARED, OWN_CORE",
    )


def test_a_child_preload_outside_its_enum_is_a_problem_of_its_setting_and_not_a_raise() -> None:
    # SAFETY: an untyped caller can pass a text in the place of the enum member; the test does the same.
    given = cast('perennial.ChildPreload', 'app')
    worker = perennial.Worker('w', isolated=perennial.IsolatedProcesses(count=1), child_preload=given)
    assert _only_problem(_create_with({'worker': worker})) == (
        perennial.CheckProblemCode.VALUE_OUT_OF_BOUND,
        'config worker.child_preload',
        "child_preload is 'app'; it is one of LIBRARY, APP, NO_PRELOAD",
    )


def test_every_unreadable_setting_of_one_app_database_with_an_unreadable_name_is_listed() -> None:
    entry = perennial.AppDatabase(
        LONE_SURROGATE, url=LONE_SURROGATE, relay_wake=perennial.RelayWake.poll(timedelta(milliseconds=1)), schema=''
    )
    created = _create_with({'app_databases': (entry, entry)})
    name = 'config app_databases.a\\ud800b'
    assert {(code, subject) for code, subject, _ in _problems(created)} == {
        (perennial.CheckProblemCode.TEXT_NOT_UTF8, name),
        (perennial.CheckProblemCode.APP_DATABASE_NAME_REPEATED, name),
        (perennial.CheckProblemCode.DATABASE_URL_MALFORMED, f'{name}.url'),
        (perennial.CheckProblemCode.VALUE_OUT_OF_BOUND, f'{name}.schema'),
        (perennial.CheckProblemCode.VALUE_OUT_OF_BOUND, f'{name}.relay_wake.every_micros'),
    }
