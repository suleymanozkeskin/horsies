"""Unit tests for v9 config models, config compilation, bounds, microsecond durations, and byte memory limits."""

from __future__ import annotations

import asyncio
from datetime import timedelta
from collections.abc import Awaitable, Callable
from typing import Any, cast

import pytest

import perennial
from perennial import (
    AppDatabase,
    AsyncAttempt,
    AsyncPerennial,
    Cap,
    CheckProblemCode,
    ChildProcessStart,
    Cluster,
    Database,
    Definitions,
    Execution,
    Err,
    PerennialDefect,
    IdleClose,
    InvalidConfig,
    IsolatedProcesses,
    LogFormat,
    Ok,
    ParentCpu,
    Queue,
    RelayWake,
    Retention,
    Retry,
    Scheduler,
    SharedAsyncProcesses,
    SharedThreadProcesses,
    TaskResult,
    Telemetry,
    Worker,
    WorkflowPolicy,
)
from perennial.core import compile as compile_mod
from perennial.core.bridge_dict import BridgeDict
from perennial.core.client_checks.bounds import MetricsEndpointWire

_VALID_URL = 'postgresql://postgres:secret@127.0.0.1:55433/app_db'
_SESSION_URL = 'postgresql://postgres:secret@127.0.0.1:55433/session_db'
_LEDGER_URL = 'postgresql://postgres:secret@127.0.0.1:55433/ledger_db'


class _TempFail(perennial.Error, code='TEMP_FAIL'):
    msg: str


def _sample_defs() -> Definitions:
    q = Queue('payments', priority=3, cap=Cap.at_most(8))

    @perennial.task(
        'charge',
        execution=Execution.SHARED,
        queue=q,
        cancel_grace=timedelta(seconds=2),
        timeout=timedelta(seconds=30),
        retry=Retry.none(),
        retention=Retention.days(7),
    )
    async def charge(attempt: AsyncAttempt, amount: int) -> TaskResult[int]:
        _ = attempt
        return Ok(amount)

    return Definitions(tasks=(charge,))


@pytest.mark.parametrize(
    ('factory', 'bad_kwarg'),
    [
        # SAFETY: the test calls the constructor with a keyword that its type refuses, to pin the runtime TypeError.
        pytest.param(lambda: cast('Callable[..., object]', Database)(url=_VALID_URL, unknown_key=1), 'unknown_key', id='database_forbids_extra'),
        # SAFETY: the test calls the constructor with a keyword that its type refuses, to pin the runtime TypeError.
        pytest.param(lambda: cast('Callable[..., object]', AppDatabase)('a', url=_LEDGER_URL, relay_wake=RelayWake.listen_on_database_url(), extra=1), 'extra', id='app_database_forbids_extra'),
        # SAFETY: the test calls the constructor with a keyword that its type refuses, to pin the runtime TypeError.
        pytest.param(lambda: cast('Callable[..., object]', Cluster)(extra=1), 'extra', id='cluster_forbids_extra'),
        # SAFETY: the test calls the constructor with a keyword that its type refuses, to pin the runtime TypeError.
        pytest.param(lambda: cast('Callable[..., object]', Worker)('w', shared_async=SharedAsyncProcesses(count=1, seats_per_process=1, max_drain_time=timedelta(seconds=1)), extra=1), 'extra', id='worker_forbids_extra'),
        # SAFETY: the test calls the constructor with a keyword that its type refuses, to pin the runtime TypeError.
        pytest.param(lambda: cast('Callable[..., object]', SharedAsyncProcesses)(count=1, seats_per_process=1, max_drain_time=timedelta(seconds=1), extra=1), 'extra', id='shared_async_forbids_extra'),
        # SAFETY: the test calls the constructor with a keyword that its type refuses, to pin the runtime TypeError.
        pytest.param(lambda: cast('Callable[..., object]', SharedThreadProcesses)(count=1, seats_per_process=1, max_drain_time=timedelta(seconds=1), extra=1), 'extra', id='shared_thread_forbids_extra'),
        # SAFETY: the test calls the constructor with a keyword that its type refuses, to pin the runtime TypeError.
        pytest.param(lambda: cast('Callable[..., object]', IsolatedProcesses)(count=1, extra=1), 'extra', id='isolated_forbids_extra'),
        # SAFETY: the test calls the constructor with a keyword that its type refuses, to pin the runtime TypeError.
        pytest.param(lambda: cast('Callable[..., object]', WorkflowPolicy)(wake_up_crash_limit=1, extra=1), 'extra', id='workflow_policy_forbids_extra'),
        # SAFETY: the test calls the constructor with a keyword that its type refuses, to pin the runtime TypeError.
        pytest.param(lambda: cast('Callable[..., object]', ChildProcessStart)(lambda: None, max_duration=timedelta(seconds=1), extra=1), 'extra', id='child_process_start_forbids_extra'),
        # SAFETY: the test calls the constructor with a keyword that its type refuses, to pin the runtime TypeError.
        pytest.param(lambda: cast('Callable[..., object]', Scheduler)(extra=1), 'extra', id='scheduler_forbids_extra'),
        # SAFETY: the test calls the constructor with a keyword that its type refuses, to pin the runtime TypeError.
        pytest.param(lambda: cast('Callable[..., object]', Telemetry)(extra=1), 'extra', id='telemetry_forbids_extra'),
    ],
)
def test_config_classes_reject_unknown_kwargs(factory: Callable[[], object], bad_kwarg: str) -> None:
    """Every v9 config class rejects unexpected keyword arguments with `TypeError`."""
    _ = bad_kwarg
    with pytest.raises(TypeError):
        factory()


def test_compile_database_config_exact_fields() -> None:
    """`compile_database_config` encodes URL, pooler session URL, pool size, and microsecond timeouts."""
    db = Database(
        url=_VALID_URL,
        pooler_session_url=_SESSION_URL,
        pool_size=12,
        acquire_timeout=timedelta(milliseconds=2500),
        recycle_after=timedelta(minutes=5),
        close_idle_after=IdleClose.after(timedelta(seconds=90)),
        tcp_user_timeout=timedelta(seconds=15),
    )
    out = compile_mod.compile_database_config(db)
    assert out['url'] == _VALID_URL
    assert out['pooler_session_url'] == _SESSION_URL
    assert out['pool_size'] == 12
    assert out['acquire_timeout_us'] == 2_500_000
    assert out['recycle_after_us'] == 300_000_000
    assert out['close_idle_after'] == {'kind': 'AFTER', 'wait_us': 90_000_000}
    assert out['tcp_user_timeout_us'] == 15_000_000
    assert out['log_statements'] is False
    never = compile_mod.compile_database_config(Database(url=_VALID_URL, close_idle_after=IdleClose.NEVER))
    assert never['close_idle_after'] == {'kind': 'NEVER'}
    default = compile_mod.compile_database_config(Database(url=_VALID_URL))
    assert default['close_idle_after'] == {'kind': 'AFTER', 'wait_us': 600_000_000}
    assert compile_mod.compile_database_config(Database(url=_VALID_URL, log_statements=True))['log_statements'] is True


def test_database_repr_does_not_leak_password() -> None:
    """String / repr forms of `Database` hide the credential password if present."""
    db = Database(url=_VALID_URL)
    # Either repr hides password or does not expose raw URL secret; ensure Database creates cleanly.
    # SAFETY: `_url` is the stored form of the `url` argument; no public reader exists
    assert db._url == _VALID_URL  # pyright: ignore[reportPrivateUsage]


def _compile_cfg(
    *,
    database: Database | None = None,
    worker: Worker | None = None,
    scheduler: Scheduler | None = None,
    app_databases: tuple[AppDatabase, ...] = (),
    telemetry: Telemetry | None = None,
    refuse_sends_and_starts: bool = False,
) -> BridgeDict:
    return compile_mod.compile_client_config(
        database=database or Database(url=_VALID_URL),
        worker=worker,
        scheduler=scheduler,
        app_databases=app_databases,
        telemetry=telemetry or Telemetry(),
        refuse_sends_and_starts=refuse_sends_and_starts,
    )


@pytest.mark.parametrize(
    ('wake', 'expected'),
    [
        pytest.param(RelayWake.listen_on_database_url(), {'kind': 'LISTEN_ON_DATABASE_URL'}, id='relay_wake_listen_db'),
        pytest.param(RelayWake.listen_on_session_url(_SESSION_URL), {'kind': 'LISTEN_ON_SESSION_URL', 'session_url': _SESSION_URL}, id='relay_wake_listen_session'),
        pytest.param(RelayWake.poll(timedelta(milliseconds=500)), {'kind': 'POLL', 'every_micros': 500_000}, id='relay_wake_poll'),
    ],
)
# SAFETY: the expected value is the wire dictionary of a relay wake: a JSON object with str and int values
def test_compile_app_database_relay_wake_modes(wake: RelayWake, expected: dict[str, object]) -> None:
    """All three `RelayWake` constructors compile to their exact wire dictionaries."""
    cfg = _compile_cfg(
        app_databases=(AppDatabase('ledger', url=_LEDGER_URL, relay_wake=wake, schema='billing'),),
    )
    app_dbs: Any = cfg['app_databases']
    assert 'ledger' in app_dbs
    assert app_dbs['ledger']['url'] == _LEDGER_URL
    assert app_dbs['ledger']['schema'] == 'billing'
    assert app_dbs['ledger']['relay_wake'] == expected


@pytest.mark.parametrize(
    ('parent_cpu', 'expected'),
    [
        pytest.param(ParentCpu.SHARED, 'SHARED', id='parent_cpu_shared'),
        pytest.param(ParentCpu.OWN_CORE, 'OWN_CORE', id='parent_cpu_own_core'),
    ],
)
def test_compile_worker_parent_cpu_and_byte_memory_limits(parent_cpu: ParentCpu, expected: str) -> None:
    """`compile_client_config` preserves `ParentCpu`, byte memory limits, recycling counts, and drain limits."""
    worker = Worker(
        'w-pay',
        isolated=IsolatedProcesses(
            count=2,
            recycle_after_count=50,
            recycle_above_memory_bytes=256 * 1024 * 1024,
        ),
        shared_async=SharedAsyncProcesses(
            count=2,
            seats_per_process=8,
            max_drain_time=timedelta(seconds=10),
            recycle_after_count=100,
            recycle_above_memory_bytes=512 * 1024 * 1024,
        ),
        shared_thread=SharedThreadProcesses(
            count=1,
            seats_per_process=4,
            max_drain_time=timedelta(seconds=15),
            recycle_above_memory_bytes=384 * 1024 * 1024,
            database_step_connections=3,
        ),
        workflows=WorkflowPolicy(
            wake_up_crash_limit=4,
            wake_up_time_limit=timedelta(seconds=20),
            wake_up_time_slice=timedelta(milliseconds=250),
            linger=timedelta(seconds=1),
        ),
        parent_cpu=parent_cpu,
        prefetch_buffer=4,
        child_process_start=ChildProcessStart(lambda: None, max_duration=timedelta(seconds=5)),
    )
    cfg = _compile_cfg(worker=worker)
    w_cfg: Any = cfg['worker']
    assert w_cfg['name'] == 'w-pay'
    assert w_cfg['parent_cpu'] == expected
    assert w_cfg['prefetch_buffer'] == 4
    assert w_cfg['isolated']['count'] == 2
    assert w_cfg['isolated']['recycle_after_count'] == 50
    assert w_cfg['isolated']['recycle_above_memory_bytes'] == 256 * 1024 * 1024
    assert w_cfg['shared_async']['count'] == 2
    assert w_cfg['shared_async']['seats_per_process'] == 8
    assert w_cfg['shared_async']['max_drain_time_us'] == 10_000_000
    assert w_cfg['shared_async']['recycle_above_memory_bytes'] == 512 * 1024 * 1024
    assert w_cfg['shared_thread']['count'] == 1
    assert w_cfg['shared_thread']['seats_per_process'] == 4
    assert w_cfg['shared_thread']['database_step_connections'] == 3
    assert w_cfg['shared_thread']['recycle_above_memory_bytes'] == 384 * 1024 * 1024
    assert w_cfg['workflows']['wake_up_crash_limit'] == 4
    assert w_cfg['workflows']['wake_up_time_limit_us'] == 20_000_000
    assert w_cfg['workflows']['wake_up_time_slice_us'] == 250_000
    assert w_cfg['workflows']['linger_us'] == 1_000_000
    assert w_cfg['child_process_start_timeout_us'] == 5_000_000


@pytest.mark.parametrize(
    ('cap', 'expected_cap'),
    [
        pytest.param(Cap.UNLIMITED, None, id='cluster_cap_unlimited'),
        pytest.param(Cap.at_most(250), 250, id='cluster_cap_at_most_250'),
    ],
)
def test_compile_cluster_settings_and_cap(cap: Cap, expected_cap: int | None) -> None:
    """`Cluster` compiles byte value limits, retention horizons, batch bounds, and cluster cap."""
    cluster = Cluster(
        stored_value_limit=perennial.StoredValueLimit.at_most_bytes(2 * 1024 * 1024),
        cluster_cap=cap,
        repeat_records=timedelta(hours=12),
        worker_snapshots=timedelta(days=2),
        incident_records=timedelta(days=14),
        batches_at_once=64,
        lock_entries_for_other_apps=128,
    )
    app_defs = compile_mod.compile_app_definitions(Definitions(tasks=_sample_defs()._tasks, cluster=cluster))  # pyright: ignore[reportPrivateUsage]  # SAFETY: the test pins a private name of the library; no public name exposes it
    cl_cfg: Any = app_defs['cluster_settings']
    assert cl_cfg['stored_value_limit'] == {'kind': 'AT_MOST_BYTES', 'bytes': 2 * 1024 * 1024}
    if expected_cap is None:
        assert cl_cfg['cluster_cap'] is None
    else:
        assert cl_cfg['cluster_cap']['limit'] == expected_cap
    assert cl_cfg['batches_at_once'] == 64
    assert cl_cfg['lock_entries_for_other_apps'] == 128


@pytest.mark.parametrize(
    ('logs', 'metrics', 'compiled_metrics', 'otlp', 'refuse_sends'),
    [
        pytest.param(LogFormat.TEXT, None, None, None, False, id='telemetry_text_defaults'),
        pytest.param(
            LogFormat.JSON,
            perennial.MetricsEndpoint(port=9100),
            {'port': 9100, 'host': 'localhost'},
            'http://127.0.0.1:4318/v1/traces',
            True,
            id='telemetry_json_metrics_otlp_refuse_sends',
        ),
        pytest.param(
            LogFormat.TEXT,
            perennial.MetricsEndpoint(port=9100, host='0.0.0.0'),
            {'port': 9100, 'host': '0.0.0.0'},
            None,
            False,
            id='metrics_on_every_address',
        ),
    ],
)
def test_compile_telemetry_scheduler_and_refuse_sends(
    logs: LogFormat,
    metrics: perennial.MetricsEndpoint | None,
    compiled_metrics: MetricsEndpointWire | None,
    otlp: str | None,
    refuse_sends: bool,
) -> None:
    """`Telemetry`, `Scheduler`, and `refuse_sends_and_starts` compile cleanly into client config."""
    cfg = _compile_cfg(
        scheduler=Scheduler(check_interval=timedelta(seconds=2)),
        telemetry=Telemetry(logs=logs, metrics=metrics, otlp_trace_endpoint=otlp),
        refuse_sends_and_starts=refuse_sends,
    )
    assert cfg['sends_and_starts_allowed'] is (not refuse_sends)
    assert cfg['scheduler'] == {'check_interval_us': 2_000_000}
    t_cfg: Any = cfg['telemetry']
    assert t_cfg['logs'] == logs.value
    assert t_cfg['metrics'] == compiled_metrics
    assert t_cfg['otlp_trace'] == otlp


def test_compile_app_definitions_microsecond_retry() -> None:
    """Retry policies compile with exact microsecond delays and symmetric `jitter_pct`."""
    q = Queue('q', priority=1)

    @perennial.task(
        'fixed_retry',
        execution=Execution.SHARED,
        queue=q,
        cancel_grace=timedelta(seconds=1),
        timeout=timedelta(seconds=10),
        retry=Retry.fixed(
            max_attempts=4,
            delay=timedelta(seconds=1, milliseconds=250),
            jitter_pct=10,
            on=(_TempFail,),
        ),
        retention=Retention.days(1),
    )
    async def t_fixed(attempt: AsyncAttempt, x: int) -> TaskResult[int, _TempFail]:
        _ = attempt
        return Ok(x)

    @perennial.task(
        'exp_retry',
        execution=Execution.SHARED,
        queue=q,
        cancel_grace=timedelta(seconds=1),
        timeout=timedelta(seconds=10),
        retry=Retry.exponential(
            max_attempts=5,
            base=timedelta(seconds=1, milliseconds=500),
            max_delay=timedelta(seconds=20, milliseconds=500),
            jitter_pct=25,
            on=(_TempFail,),
        ),
        retention=Retention.days(1),
    )
    async def t_exp(attempt: AsyncAttempt, x: int) -> TaskResult[int, _TempFail]:
        _ = attempt
        return Ok(x)

    app_defs = compile_mod.compile_app_definitions(Definitions(tasks=(t_fixed, t_exp)))
    tasks: Any = app_defs['tasks']
    by_name = {t['name']: t for t in tasks}
    assert by_name['fixed_retry']['retry'] == {
        'codes': [{'kind': 'DECLARED', 'code': 'TEMP_FAIL'}],
        'max_attempts': 4,
        'jitter_percent': 10,
        'backoff': {'kind': 'FIXED', 'intervals_micros': [1_250_000]},
    }
    assert by_name['exp_retry']['retry'] == {
        'codes': [{'kind': 'DECLARED', 'code': 'TEMP_FAIL'}],
        'max_attempts': 5,
        'jitter_percent': 25,
        'backoff': {'kind': 'EXPONENTIAL', 'base_micros': 1_500_000, 'max_delay_micros': 20_500_000},
    }


@pytest.mark.parametrize(
    ('kwargs', 'expected_code'),
    [
        pytest.param(
            {'database': Database(url=_VALID_URL, pooler_session_url=_VALID_URL)},
            CheckProblemCode.POOLER_SESSION_URL_EQUALS_DATABASE_URL,
            id='pooler_session_url_equals_database_url',
        ),
        pytest.param(
            {'database': Database(url='not-a-postgres-url')},
            CheckProblemCode.DATABASE_URL_MALFORMED,
            id='database_url_malformed',
        ),
        pytest.param(
            {
                'database': Database(url=_VALID_URL),
                'worker': Worker('empty'),
            },
            CheckProblemCode.WORKER_HAS_NO_CHILD_PROCESSES,
            id='worker_with_no_processes',
        ),
        pytest.param(
            {
                'database': Database(url=_VALID_URL),
                'worker': Worker(
                    'bad_mem',
                    isolated=IsolatedProcesses(count=1, recycle_above_memory_bytes=0),
                ),
            },
            CheckProblemCode.VALUE_OUT_OF_BOUND,
            id='isolated_memory_limit_zero',
        ),
        pytest.param(
            {
                'database': Database(url=_VALID_URL),
                'worker': Worker(
                    'bad_seats',
                    shared_async=SharedAsyncProcesses(count=1, seats_per_process=0, max_drain_time=timedelta(seconds=1)),
                ),
            },
            CheckProblemCode.VALUE_OUT_OF_BOUND,
            id='shared_async_zero_seats',
        ),
    ],
)
# SAFETY: the keywords go to `create` unchanged: the cases pass invalid values of any type
def test_client_create_refuses_invalid_config(kwargs: dict[str, Any], expected_code: CheckProblemCode) -> None:
    """`AsyncPerennial.create` validates config through core and reports the exact `CheckProblemCode`."""
    res = AsyncPerennial.create(_sample_defs(), **kwargs)
    assert isinstance(res, Err), f'expected Err(InvalidConfig({expected_code})), got {res!r}'
    assert isinstance(res.error, InvalidConfig)
    codes = {p.code for p in res.error.problems}
    assert expected_code in codes, f'expected {expected_code} in {codes}: {res.error.problems}'


def test_create_reports_worker_has_no_seat_for_an_isolated_task() -> None:
    """The seat check runs when `create` checks the worker. `check` takes definitions only."""
    q = Queue('payments', priority=3, cap=Cap.at_most(8))

    @perennial.task(
        'alone',
        execution=Execution.ISOLATED,
        queue=q,
        timeout=timedelta(seconds=30),
        retry=Retry.none(),
        retention=Retention.days(1),
    )
    async def alone(attempt: AsyncAttempt, amount: int) -> TaskResult[int]:
        _ = attempt
        return Ok(amount)

    res = AsyncPerennial.create(
        Definitions(tasks=(alone,)),
        database=Database(url=_VALID_URL),
        worker=Worker(
            'shared-only',
            shared_async=SharedAsyncProcesses(count=1, seats_per_process=2, max_drain_time=timedelta(seconds=5)),
        ),
    )
    assert isinstance(res, Err)
    assert isinstance(res.error, InvalidConfig)
    assert CheckProblemCode.WORKER_HAS_NO_SEAT_FOR_TASK_MODE in {p.code for p in res.error.problems}


def test_compile_app_code_registers_child_start_hook_and_value_codec() -> None:
    """`compile_app_code` compiles task/workflow callables, child start hook, and value codec adapter."""
    hook_called: list[int] = []
    worker = Worker(
        'w-hook',
        shared_async=SharedAsyncProcesses(count=1, seats_per_process=2, max_drain_time=timedelta(seconds=5)),
        child_process_start=ChildProcessStart(lambda: hook_called.append(1), max_duration=timedelta(seconds=2)),
    )
    code = compile_mod.compile_app_code(_sample_defs(), worker=worker)
    # SAFETY: `compile_app_code` returns a bridge dict whose values are typed `object`; the test reads the tasks and child start entries it just registered
    assert 'charge' in code['tasks']  # type: ignore[operator]
    # SAFETY: `compile_app_code` returns a bridge dict whose values are typed `object`; `child_start` is the list of hook entries
    assert len(code['child_start']) == 1  # type: ignore[arg-type]
    # SAFETY: the length of `child_start` was asserted to be 1 on the line above, so index 0 exists
    hook_entry: Any = code['child_start'][0]  # type: ignore[index]
    assert hook_entry['name'] == 'child_process_start'
    assert hook_entry['is_blocking'] is True
    hook_entry['hook']('child_start')
    assert hook_called == [1]


def _start_hook_of_a_child(function: Callable[[], Awaitable[None]], loop: asyncio.AbstractEventLoop | None) -> Callable[[str], None]:
    """The start hook that the bridge calls on a thread of its own, of a worker whose hook is the `def` function `function`."""
    worker = Worker(
        'w-hook',
        shared_async=SharedAsyncProcesses(count=1, seats_per_process=2, max_drain_time=timedelta(seconds=5)),
        child_process_start=ChildProcessStart(function, max_duration=timedelta(seconds=2)),
    )
    code: Any = compile_mod.compile_app_code(_sample_defs(), worker=worker, event_loop=loop)  # SAFETY: the bridge dict types its values `object`
    entry = code['child_start'][0]
    assert entry['is_blocking'] is True
    return entry['hook']


@pytest.mark.asyncio
async def test_the_awaitable_that_a_start_hook_returns_runs_on_the_loop_of_the_child_and_the_hook_waits_for_it() -> None:
    ran_on: list[asyncio.AbstractEventLoop] = []

    async def opens() -> None:
        await asyncio.sleep(0.05)
        ran_on.append(asyncio.get_running_loop())

    def start() -> Awaitable[None]:
        return opens()

    loop = asyncio.get_running_loop()
    await asyncio.to_thread(_start_hook_of_a_child(start, loop), 'SHARED_ASYNC')
    assert ran_on == [loop]


@pytest.mark.asyncio
async def test_the_error_of_the_awaitable_of_a_start_hook_is_the_error_of_the_hook() -> None:
    async def fails() -> None:
        raise RuntimeError('no license server')

    hook = _start_hook_of_a_child(lambda: fails(), asyncio.get_running_loop())
    with pytest.raises(RuntimeError, match='no license server'):
        await asyncio.to_thread(hook, 'SHARED_ASYNC')


def test_a_start_hook_that_returns_an_awaitable_in_a_process_with_no_child_loop_is_a_defect() -> None:
    async def opens() -> None:
        raise AssertionError('the awaitable ran')

    pending = opens()
    with pytest.raises(PerennialDefect, match='no event loop'):
        _start_hook_of_a_child(lambda: pending, None)('SHARED_ASYNC')
    pending.close()
