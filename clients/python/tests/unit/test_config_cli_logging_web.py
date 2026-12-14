"""Unit tests for config compilation, microsecond retry, CLI, logging, telemetry, worker loader, and web ASGI."""

from __future__ import annotations

import logging
import signal
import types
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

import pytest

import horsies
from horsies.core import cli as cli_mod
from horsies.core import compile as compile_mod
from horsies.core import logging as log_mod
from horsies.core import telemetry as tel_mod
from horsies.core import web as web_mod
from horsies.core.worker import child_main, load_app_object


@horsies.error('TEMP_FAIL')
@dataclass(frozen=True)
class _TempFail:
    msg: str


def test_compile_client_config_and_byte_memory_limits() -> None:
    """`compile_client_config` preserves byte memory limits, ParentCpu, OTLP endpoint, and database timeouts."""
    q = horsies.Queue('payments', priority=3, cap=horsies.Cap.at_most(8))

    @horsies.task(
        'charge',
        execution=horsies.Execution.shared_async(q, cancel_grace=timedelta(seconds=2)),
        timeout=timedelta(seconds=30),
        retry=horsies.Retry.none(),
        retention=horsies.Retention.days(7),
    )
    async def charge(attempt: horsies.AsyncAttempt, amount: int) -> horsies.TaskResult[int]:
        _ = attempt
        return horsies.Ok(amount)

    defs = horsies.Definitions(tasks=(charge,))
    db = horsies.Database(
        url='postgresql://postgres@127.0.0.1:55433/db',
        pooler_session_url='postgresql://postgres@127.0.0.1:55433/session_db',
        pool_size=10,
        acquire_timeout=timedelta(milliseconds=2500),
        recycle_after=timedelta(minutes=5),
        tcp_user_timeout=timedelta(seconds=15),
    )
    worker = horsies.Worker(
        'w-pay',
        isolated=horsies.IsolatedProcesses(
            count=2,
            recycle_after_count=50,
            recycle_above_memory_bytes=256 * 1024 * 1024,
        ),
        shared_async=horsies.SharedAsyncProcesses(
            count=2,
            seats_per_process=8,
            max_drain_time=timedelta(seconds=10),
            recycle_after_count=100,
            recycle_above_memory_bytes=512 * 1024 * 1024,
        ),
        shared_thread=horsies.SharedThreadProcesses(
            count=1,
            seats_per_process=4,
            max_drain_time=timedelta(seconds=15),
            recycle_above_memory_bytes=384 * 1024 * 1024,
        ),
        workflows=horsies.WorkflowPolicy(wake_up_crash_limit=4, linger=timedelta(seconds=1)),
        parent_cpu=horsies.ParentCpu.OWN_CORE,
        child_process_start=horsies.ChildProcessStart(lambda: None, max_duration=timedelta(seconds=5)),
    )
    telemetry = horsies.Telemetry(
        metrics_port=9100,
        otlp_trace_endpoint='http://127.0.0.1:4318/v1/traces',
        logs=horsies.LogFormat.JSON,
    )
    cfg = compile_mod.compile_client_config(
        defs,
        database=db,
        worker=worker,
        scheduler=horsies.Scheduler(check_interval=timedelta(seconds=2)),
        app_databases=(
            horsies.AppDatabase(
                'billing',
                url='postgresql://postgres@127.0.0.1:55433/billing',
                relay_wake=horsies.RelayWake.listen_on_database_url(),
            ),
        ),
        telemetry=telemetry,
        refuse_sends_and_starts=True,
    )
    assert cfg['sends_and_starts_allowed'] is False
    db_cfg: Any = cfg['database']
    assert db_cfg['pool_size'] == 10
    assert db_cfg['acquire_timeout_us'] == 2_500_000
    assert db_cfg['pooler_session_url'] == 'postgresql://postgres@127.0.0.1:55433/session_db'
    w_cfg: Any = cfg['worker']
    assert w_cfg['parent_cpu'] == 'OWN_CORE'
    assert w_cfg['isolated']['recycle_above_memory_bytes'] == 256 * 1024 * 1024
    assert w_cfg['shared_async']['recycle_above_memory_bytes'] == 512 * 1024 * 1024
    assert w_cfg['shared_thread']['recycle_above_memory_bytes'] == 384 * 1024 * 1024
    t_cfg: Any = cfg['telemetry']
    assert t_cfg['metrics_port'] == 9100
    assert t_cfg['otlp_trace'] == 'http://127.0.0.1:4318/v1/traces'
    assert t_cfg['logs'] == 'JSON'


def test_compile_app_definitions_microsecond_retry() -> None:
    """Retry policies compile with exact microsecond delays and symmetric `jitter_pct`."""
    q = horsies.Queue('q', priority=1)

    @horsies.task(
        'fixed_retry',
        execution=horsies.Execution.shared_async(q, cancel_grace=timedelta(seconds=1)),
        timeout=timedelta(seconds=10),
        retry=horsies.Retry.fixed(
            max_attempts=4,
            delay=timedelta(seconds=1, milliseconds=250),
            jitter_pct=10,
            on=(_TempFail,),
        ),
        retention=horsies.Retention.days(1),
    )
    async def t_fixed(attempt: horsies.AsyncAttempt, x: int) -> horsies.TaskResult[int, _TempFail]:
        _ = attempt
        return horsies.Ok(x)

    @horsies.task(
        'exp_retry',
        execution=horsies.Execution.shared_async(q, cancel_grace=timedelta(seconds=1)),
        timeout=timedelta(seconds=10),
        retry=horsies.Retry.exponential(
            max_attempts=5,
            base=timedelta(seconds=1, milliseconds=500),
            max_delay=timedelta(seconds=20, milliseconds=500),
            jitter_pct=25,
            on=(_TempFail,),
        ),
        retention=horsies.Retention.days(1),
    )
    async def t_exp(attempt: horsies.AsyncAttempt, x: int) -> horsies.TaskResult[int, _TempFail]:
        _ = attempt
        return horsies.Ok(x)

    app_defs, _checks = compile_mod.compile_app_definitions(horsies.Definitions(tasks=(t_fixed, t_exp)))
    tasks: Any = app_defs['tasks']
    by_name = {t['name']: t for t in tasks}
    assert by_name['fixed_retry']['retry'] == {
        'kind': 'FIXED',
        'intervals_us': [1_250_000],
        'max_retries': 3,
        'jitter_pct': 10,
        'retry_for': ['TEMP_FAIL'],
    }
    assert by_name['exp_retry']['retry'] == {
        'kind': 'EXPONENTIAL',
        'base_us': 1_500_000,
        'max_retries': 4,
        'jitter_pct': 25,
        'max_delay_us': 20_500_000,
        'retry_for': ['TEMP_FAIL'],
    }


def test_telemetry_recorder_and_logging() -> None:
    """Producer metrics recorder and logging setup work cleanly without raising."""
    log_mod.configure_logging(logging.INFO)
    logger = logging.getLogger('horsies.test_unit')
    assert logger.getEffectiveLevel() <= logging.INFO

    pm = tel_mod.ProducerMetrics()
    t0 = pm.start_timer()
    pm.record_task_send('charge', 'payments', horsies.Ok('sent'), t0)
    pm.record_workflow_start('order_flow', horsies.Ok('started'), t0)


def test_web_asgi_intent_header_and_auth() -> None:
    """Web ASGI helper extracts `X-Horsies-Intent` case-insensitively and strips `root_path`."""
    headers = [(b'Host', b'example.test'), (b'X-Horsies-Intent', b'pause-queue'), (b'Content-Type', b'application/json')]
    assert web_mod._extract_header(headers, web_mod._INTENT_HEADER_LOWER) == 'pause-queue'  # pyright: ignore[reportPrivateUsage]
    assert web_mod._extract_header(headers, web_mod._CONTENT_TYPE_LOWER) == 'application/json'  # pyright: ignore[reportPrivateUsage]
    assert web_mod._strip_root_path('/ops/horsies/api/health', '/ops/horsies') == '/api/health'  # pyright: ignore[reportPrivateUsage]
    assert web_mod._strip_root_path('/api/health', '') == '/api/health'  # pyright: ignore[reportPrivateUsage]


def test_cli_parsing_and_check_command(monkeypatch: pytest.MonkeyPatch) -> None:
    """`horsies check` runs on a loaded `Definitions` object and returns exit code 0 when valid."""
    q = horsies.Queue('q', priority=1)

    @horsies.task(
        'cli_ping',
        execution=horsies.Execution.shared_async(q, cancel_grace=timedelta(seconds=1)),
        timeout=timedelta(seconds=5),
        retry=horsies.Retry.none(),
        retention=horsies.Retention.days(1),
    )
    async def cli_ping(attempt: horsies.AsyncAttempt, x: str) -> horsies.TaskResult[str]:
        _ = attempt
        return horsies.Ok(x)

    fake_mod = types.ModuleType('_horsies_cli_test_mod')
    fake_mod.DEFS = horsies.Definitions(tasks=(cli_ping,))  # type: ignore[attr-defined]
    monkeypatch.setitem(__import__('sys').modules, '_horsies_cli_test_mod', fake_mod)

    rc = cli_mod.main(['check', '_horsies_cli_test_mod:DEFS'])
    assert rc == cli_mod.EXIT_OK

    bad_rc = cli_mod.main(['installation', 'reset', '_horsies_cli_test_mod:DEFS', 'not-a-uuid'])
    assert bad_rc == cli_mod.EXIT_BAD_ARGS


def test_worker_loader_and_signal_handlers(monkeypatch: pytest.MonkeyPatch) -> None:
    """`load_app_object` resolves `module:attr` locators and child signal setup uses SIG_IGN/no-op."""
    fake_mod = types.ModuleType('_horsies_loader_test_mod')
    sentinel = object()
    fake_mod.APP = sentinel  # type: ignore[attr-defined]
    monkeypatch.setitem(__import__('sys').modules, '_horsies_loader_test_mod', fake_mod)

    assert load_app_object('_horsies_loader_test_mod:APP') is sentinel
    with pytest.raises((ValueError, ModuleNotFoundError)):
        load_app_object('missing_colon_locator')

    prev_int = signal.getsignal(signal.SIGINT)
    prev_term = signal.getsignal(signal.SIGTERM)
    try:
        child_main.install_child_signal_handlers()
        assert signal.getsignal(signal.SIGINT) == signal.SIG_IGN
        term_handler = signal.getsignal(signal.SIGTERM)
        assert callable(term_handler)
        assert term_handler != signal.SIG_IGN
    finally:
        signal.signal(signal.SIGINT, prev_int)
        signal.signal(signal.SIGTERM, prev_term)
