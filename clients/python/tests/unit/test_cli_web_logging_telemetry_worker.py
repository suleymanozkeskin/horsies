"""Unit tests for CLI, ASGI web shell, logging, telemetry, worker/preload glue, and caller_tx driver adapters."""

from __future__ import annotations

import array
import ctypes
import dataclasses
import errno as errno_module
import logging
import os
import signal
import socket
import sys
import types
import uuid
from datetime import datetime, timedelta, timezone
from collections.abc import Callable, Iterator, MutableMapping, Sequence
from typing import Any

import pytest

import perennial

import perennial.sets
import perennial._core as _core
from perennial import (
    AsyncAttempt,
    AsyncPerennial,
    CallName,
    CheckProblemCode,
    ConfigProblem,
    Database,
    Definitions,
    DeployError,
    Execution,
    Perennial,
    InvalidCall,
    KeyConflict,
    LiveCheckReport,
    LiveCheckPassed,
    CheckSubject,
    NoSourceCause,
    NoSourceLocation,
    NotChecked,
    Started,
    DurableRunRef,
    WorkflowRunId,
    TaskRunRef,
    NotSent,
    Sent,
    DeployCode,
    InvalidCallCode,
    TransientCode,
    ReasonSubject,
    Err,
    Ok,
    Queue,
    Retention,
    Retry,
    RunLimitFull,
    TaskResult,
    TaskRunId,
    TransientError,
    WorkerStopCause,
    WorkerStopped,
)
from perennial._catalog import producer_metrics as cat_pm
from perennial._reasons import PerennialDefect
from perennial._runs import WORKER_EXIT_CODE_NUMBERS, WorkerExitCode
from perennial.core import caller_tx as tx_mod
from perennial.core import cli as cli_mod
from perennial.core import logging as log_mod
from perennial.core import telemetry as tel_mod
from perennial.core import web as web_mod
from perennial.core.worker import child_main, load_app_object, preload_main
from perennial.core.worker.arguments import BadArguments, ProcessArguments, parse_process_arguments


# SAFETY: an ASGI message is the mutable mapping of the ASGI spec, the same type that the web shell takes
_AsgiMessage = MutableMapping[str, Any]


def _sample_defs() -> Definitions:
    q = Queue('cli_q', priority=1)

    @perennial.task(
        'cli_ping',
        execution=Execution.SHARED,
        queue=q,
        cancel_grace=timedelta(seconds=1),
        timeout=timedelta(seconds=5),
        retry=Retry.none(),
        retention=Retention.days(1),
    )
    async def cli_ping(attempt: AsyncAttempt, x: str) -> TaskResult[str]:
        _ = attempt
        return Ok(x)

    return Definitions(tasks=(cli_ping,))


def _sample_invalid_defs() -> Definitions:
    q = Queue('', priority=1)

    @perennial.task(
        'bad_t',
        execution=Execution.SHARED,
        queue=q,
        cancel_grace=timedelta(seconds=1),
        timeout=timedelta(seconds=5),
        retry=Retry.none(),
        retention=Retention.days(1),
    )
    async def bad_t(attempt: AsyncAttempt, x: str) -> TaskResult[str]:
        _ = attempt
        return Ok(x)

    return Definitions(tasks=(bad_t,))


def _install_fake_mod(monkeypatch: pytest.MonkeyPatch, name: str, **attrs: object) -> None:
    mod = types.ModuleType(name)
    for k, v in attrs.items():
        # kein-slop: ignore[no-dynamic-getattr] -- the attribute names are the keyword names of the caller: the fake module takes any names
        setattr(mod, k, v)
    monkeypatch.setitem(sys.modules, name, mod)


# --- CLI tests


@pytest.mark.parametrize(
    ('argv', 'expected_code'),
    [
        pytest.param(['--help'], cli_mod.EXIT_OK, id='help_exits_0'),
        pytest.param([], cli_mod.EXIT_USAGE_INVALID, id='no_subcommand_bad_args'),
        pytest.param(['unknown-cmd'], cli_mod.EXIT_USAGE_INVALID, id='unknown_subcommand_bad_args'),
        pytest.param(['check'], cli_mod.EXIT_USAGE_INVALID, id='check_missing_app'),
        pytest.param(['worker'], cli_mod.EXIT_USAGE_INVALID, id='worker_missing_app'),
        pytest.param(['installation', 'reset', 'm:a'], cli_mod.EXIT_USAGE_INVALID, id='reset_missing_current'),
    ],
)
def test_cli_argument_parsing_exit_codes(argv: list[str], expected_code: int) -> None:
    """CLI argument parser maps help and malformed arguments to exact exit codes."""
    assert cli_mod.main(argv) == expected_code


def test_cli_check_definitions_valid_invalid_and_live_rejected(monkeypatch: pytest.MonkeyPatch) -> None:
    """`perennial check` returns EXIT_OK on valid `Definitions`, EXIT_PROBLEMS on invalid, EXIT_USAGE_INVALID for `--live`."""
    _install_fake_mod(
        monkeypatch,
        '_perennial_cli_defs_mod',
        VALID=_sample_defs(),
        INVALID=_sample_invalid_defs(),
        WRONG=123,
    )
    assert cli_mod.main(['check', '_perennial_cli_defs_mod:VALID']) == cli_mod.EXIT_OK
    assert cli_mod.main(['check', '_perennial_cli_defs_mod:INVALID']) == cli_mod.EXIT_PROBLEMS
    assert cli_mod.main(['check', '--live', '_perennial_cli_defs_mod:VALID']) == cli_mod.EXIT_USAGE_INVALID
    assert cli_mod.main(['check', '_perennial_cli_defs_mod:WRONG']) == cli_mod.EXIT_USAGE_INVALID
    assert cli_mod.main(['check', '_no_such_module_xyz:APP']) == cli_mod.EXIT_IMPORT_ERROR


@pytest.mark.parametrize(
    ('live_outcome', 'expected_rc'),
    [
        pytest.param(LiveCheckPassed(installation='id', short_samples=()), cli_mod.EXIT_OK, id='live_ok'),
        pytest.param(
            LiveCheckReport(problems=(), findings=(ConfigProblem(code=CheckProblemCode.SYNCHRONOUS_REPLICATION_OFF, severity='FINDING', subject=CheckSubject(text='db'), detail='warn', location=NoSourceLocation(cause=NoSourceCause.NOT_CAPTURED)),), installation='id', short_samples=()),
            cli_mod.EXIT_FINDINGS,
            id='live_warning_only_findings',
        ),
        pytest.param(
            LiveCheckReport(problems=(ConfigProblem(code=CheckProblemCode.APP_DATABASE_OUTBOX_MISSING, severity='PROBLEM', subject=CheckSubject(text='db'), detail='missing', location=NoSourceLocation(cause=NoSourceCause.NOT_CAPTURED)),), findings=(), installation='id', short_samples=()),
            cli_mod.EXIT_PROBLEMS,
            id='live_problem',
        ),
        pytest.param(
            NotChecked(TransientError(code=TransientCode.DATABASE_UNREACHABLE, subject=ReasonSubject(call=CallName.CHECK_LIVE, target=None), detail='down')),
            cli_mod.EXIT_TRANSIENT,
            id='live_transient',
        ),
        pytest.param(
            NotChecked(DeployError(code=DeployCode.DATABASE_SCHEMA_OBJECT_MISSING, subject=ReasonSubject(call=CallName.CHECK_LIVE, target=None), detail='missing')),
            cli_mod.EXIT_DEPLOYMENT_PROBLEM,
            id='live_deploy_error',
        ),
    ],
)
def test_cli_check_live_exit_codes(
    monkeypatch: pytest.MonkeyPatch, live_outcome: perennial.sets.LiveCheckOutcome, expected_rc: int
) -> None:
    """`perennial check --live` maps every live-check outcome to its documented exit code."""
    created = Perennial.create(_sample_defs(), database=Database(url='postgresql://postgres@127.0.0.1:55433/db'))
    assert isinstance(created, Ok)
    app = created.value
    # SAFETY: the monkeypatch replaces the method on the bound ops object; the test ignores the self argument
    def _check_live(_self: object) -> perennial.sets.LiveCheckOutcome:
        return live_outcome

    monkeypatch.setattr(type(app.ops), 'check_live', _check_live)
    def fake_oldest_transaction_line(_app: perennial.Perennial) -> str:
        return '[TRANSACTION] the line of the core'

    monkeypatch.setattr(cli_mod, '_oldest_transaction_line', fake_oldest_transaction_line)
    _install_fake_mod(monkeypatch, '_perennial_cli_live_mod', APP=app)
    assert cli_mod.main(['check', '--live', '_perennial_cli_live_mod:APP']) == expected_rc


@pytest.mark.parametrize(
    ('serve_outcome', 'expected_rc'),
    [
        pytest.param(Ok(WorkerStopped(cause=WorkerStopCause.STOP_SIGNAL, stopped_at=datetime(2026, 6, 1, tzinfo=timezone.utc))), cli_mod.EXIT_OK, id='worker_stopped_ok'),
        pytest.param(
            Err(TransientError(code=TransientCode.DATABASE_UNREACHABLE, subject=ReasonSubject(call=CallName.SERVE, target=None), detail='down')),
            WORKER_EXIT_CODE_NUMBERS[WorkerExitCode.TRANSIENT_ERROR],
            id='worker_transient',
        ),
        pytest.param(
            Err(DeployError(code=DeployCode.DATABASE_SCHEMA_NEWER_THAN_CLIENT, subject=ReasonSubject(call=CallName.SERVE, target=None), detail='newer')),
            WORKER_EXIT_CODE_NUMBERS[WorkerExitCode.DEPLOYMENT_PROBLEM],
            id='worker_deploy_problem',
        ),
        pytest.param(
            Err(DeployError(code=DeployCode.CHILD_START_HOOK_FAILED, subject=ReasonSubject(call=CallName.SERVE, target=None), detail='the hook failed')),
            WORKER_EXIT_CODE_NUMBERS[WorkerExitCode.DEPLOYMENT_PROBLEM_MAY_CLEAR],
            id='worker_deploy_problem_that_may_clear',
        ),
        pytest.param(
            Err(InvalidCall(code=InvalidCallCode.NAME_INVALID, field='worker', subject=ReasonSubject(call=CallName.SERVE, target=None), detail='bad name')),
            WORKER_EXIT_CODE_NUMBERS[WorkerExitCode.CONFIG_INVALID],
            id='worker_config_invalid',
        ),
        pytest.param(
            Err(InvalidCall(code=InvalidCallCode.WORKER_CONFIG_MISSING, field='worker', subject=ReasonSubject(call=CallName.SERVE, target=None), detail='missing')),
            WORKER_EXIT_CODE_NUMBERS[WorkerExitCode.WORKER_CONFIG_MISSING],
            id='worker_config_missing',
        ),
    ],
)
def test_cli_worker_exit_codes(
    monkeypatch: pytest.MonkeyPatch, serve_outcome: perennial.Ok[perennial.WorkerStopped] | perennial.Err[perennial.InvalidCall[perennial.sets.ServeInvalid] | perennial.DeployError[perennial.sets.ServeDeploy] | perennial.TransientError[perennial.sets.ServeTransient]], expected_rc: int
) -> None:
    """`perennial worker` maps `WorkerStopped`, `TransientError`, `InvalidCall`, import error, and wrong type."""
    created = Perennial.create(_sample_defs(), database=Database(url='postgresql://postgres@127.0.0.1:55433/db'))
    assert isinstance(created, Ok)
    app = created.value
    def _serve(_self: Perennial) -> perennial.Ok[perennial.WorkerStopped] | perennial.Err[perennial.InvalidCall[perennial.sets.ServeInvalid] | perennial.DeployError[perennial.sets.ServeDeploy] | perennial.TransientError[perennial.sets.ServeTransient]]:
        return serve_outcome

    monkeypatch.setattr(Perennial, 'serve', _serve)
    _install_fake_mod(monkeypatch, '_perennial_cli_wk_mod', APP=app, BAD='not_app')
    assert cli_mod.main(['worker', '_perennial_cli_wk_mod:APP']) == expected_rc
    assert cli_mod.main(['worker', '_perennial_cli_wk_mod:BAD']) == WORKER_EXIT_CODE_NUMBERS[WorkerExitCode.CONFIG_INVALID]
    assert cli_mod.main(['worker', '_no_such_worker_mod:APP']) == WORKER_EXIT_CODE_NUMBERS[WorkerExitCode.MODULE_IMPORT_FAILED]
    assert len(set(WORKER_EXIT_CODE_NUMBERS.values())) == len(WorkerExitCode)
    assert 7 not in WORKER_EXIT_CODE_NUMBERS.values()


@pytest.mark.parametrize(
    ('core_reply', 'expected_rc'),
    [
        pytest.param({'kind': 'RESET', 'previous': 'old', 'current': 'new'}, cli_mod.EXIT_OK, id='reset_ok'),
        pytest.param({'kind': 'CURRENT_DIFFERS', 'stored': 'other'}, cli_mod.EXIT_DEPLOYMENT_PROBLEM, id='reset_current_differs'),
        pytest.param({'kind': 'NOT_RECORDED'}, cli_mod.EXIT_DEPLOYMENT_PROBLEM, id='reset_not_recorded'),
        pytest.param({'kind': 'NO_INSTALLATION_TABLE'}, cli_mod.EXIT_DEPLOYMENT_PROBLEM, id='reset_no_table'),
        pytest.param({'kind': 'OUTCOME_UNKNOWN', 'message': 'lost'}, cli_mod.EXIT_TRANSIENT, id='reset_outcome_unknown'),
        pytest.param({'kind': 'FAILED', 'message': 'db err'}, cli_mod.EXIT_TRANSIENT, id='reset_failed'),
        pytest.param(
            {'kind': 'FAILED', 'message': 'another family', 'code': 'DATABASE_OF_OTHER_CLIENT_FAMILY'},
            cli_mod.EXIT_DEPLOYMENT_PROBLEM,
            id='reset_other_family',
        ),
    ],
)
def test_cli_installation_reset_outcomes(
    # SAFETY: the core reply is a `dict[str, object]` in the extension stub (`_core.pyi`); the test supplies replies of that shape
    monkeypatch: pytest.MonkeyPatch, core_reply: dict[str, object], expected_rc: int
) -> None:
    """`perennial installation reset` maps every core reply kind and invalid UUID to its exact exit code."""
    created = AsyncPerennial.create(_sample_defs(), database=Database(url='postgresql://postgres@127.0.0.1:55433/db'))
    assert isinstance(created, Ok)
    _install_fake_mod(monkeypatch, '_perennial_cli_reset_mod', APP=created.value, BAD=42)
    # SAFETY: the test pins the private `reset_installation_blocking`; no public name reaches it of the core module
    def _reset_blocking(_cfg: object, _u: object, _loop: object) -> dict[str, object]:
        return core_reply

    # SAFETY: the test pins the private `reset_installation_blocking`; no public name reaches it of the core module
    monkeypatch.setattr(_core, 'reset_installation_blocking', _reset_blocking)
    uid = str(uuid.uuid4())
    assert cli_mod.main(['installation', 'reset', '_perennial_cli_reset_mod:APP', '--current', uid]) == expected_rc
    assert cli_mod.main(['installation', 'reset', '_perennial_cli_reset_mod:APP', '--current', 'not-a-uuid']) == cli_mod.EXIT_USAGE_INVALID
    assert cli_mod.main(['installation', 'reset', '_perennial_cli_reset_mod:BAD', '--current', uid]) == cli_mod.EXIT_USAGE_INVALID
    assert cli_mod.main(['installation', 'reset', '_missing_reset_mod:APP', '--current', uid]) == cli_mod.EXIT_IMPORT_ERROR


# --- Web ASGI tests


@pytest.mark.parametrize(
    ('path', 'root_path', 'expected'),
    [
        pytest.param('/ops/perennial/api/health', '/ops/perennial', '/api/health', id='strip_mount_prefix'),
        pytest.param('/ops/perennial', '/ops/perennial', '/', id='strip_exact_mount_gives_root'),
        pytest.param('/api/health', '', '/api/health', id='no_root_path'),
        pytest.param('', '', '/', id='empty_path_gives_root'),
        pytest.param('/other/path', '/ops', '/other/path', id='non_matching_root_path'),
    ],
)
def test_web_asgi_strip_root_path(path: str, root_path: str, expected: str) -> None:
    """`_strip_root_path` normalizes mounted and unmounted ASGI paths."""
    # SAFETY: the test pins the private `_strip_root_path`; no public name reaches it
    assert web_mod._strip_root_path(path, root_path) == expected  # pyright: ignore[reportPrivateUsage]


def test_web_asgi_joins_the_values_of_a_repeated_header_under_its_lower_case_name() -> None:
    headers = [(b'Host', b'localhost'), (b'Cookie', b'a=1'), (b'cookie', b'b=2'), (b'HOST', b'other.example')]
    # SAFETY: the test pins the private `_headers_by_name`; no public name reaches it
    found = web_mod._headers_by_name(headers)  # pyright: ignore[reportPrivateUsage]
    assert found == {'host': 'localhost, other.example', 'cookie': 'a=1; b=2'}


@pytest.mark.asyncio
async def test_web_asgi_lifespan_unsupported_scope_and_413_body_limit() -> None:
    """`AsgiWebUi` handles lifespan startup/shutdown, closes a WebSocket, and returns 413 past body limit."""

    class _FakeHandler:
        max_request_body_bytes = 8

        def headers_of_own_answers(self) -> list[tuple[str, str]]:
            return [('cache-control', 'no-store')]

        def route_access(self, method: str, path: str) -> types.SimpleNamespace:
            _ = (method, path)
            return types.SimpleNamespace(need='VIEW')

        async def handle_async(self, req: _core.WebRequest) -> types.SimpleNamespace:
            assert req is not None
            return types.SimpleNamespace(status=200, headers=[('content-type', 'text/plain')], body=b'ok-handled')

    ui = object.__new__(web_mod.AsgiWebUi)
    # SAFETY: `_FakeHandler` has the `route_access` and `handle_async` members that the web shell calls on its core handler
    ui._handler = _FakeHandler()  # type: ignore[assignment]
    # SAFETY: the test pins the private `_allow_commands`; no public name reaches it of the web shell, set to select the grant matrix row
    ui._allow_commands = False  # pyright: ignore[reportPrivateUsage]
    # SAFETY: the test pins the private `_access`; the web shell is made with no core handler
    ui._access = perennial.WebAccess.open_to_every_caller(hosts=['localhost'])  # pyright: ignore[reportPrivateUsage]

    # 1. Lifespan handshake.
    life_in: Iterator[_AsgiMessage] = iter([{'type': 'lifespan.startup'}, {'type': 'lifespan.shutdown'}])
    life_out: list[_AsgiMessage] = []

    async def _recv_life() -> _AsgiMessage:
        return next(life_in)

    async def _send_life(msg: _AsgiMessage) -> None:
        life_out.append(dict(msg))

    await ui({'type': 'lifespan'}, _recv_life, _send_life)
    assert [m['type'] for m in life_out] == ['lifespan.startup.complete', 'lifespan.shutdown.complete']

    # 2. A client can ask for a WebSocket, so it is closed before its accept. A scope type that ASGI does not have is a defect.
    socket_in: Iterator[_AsgiMessage] = iter([{'type': 'websocket.connect'}])
    socket_out: list[_AsgiMessage] = []

    async def _recv_socket() -> _AsgiMessage:
        return next(socket_in)

    async def _send_socket(msg: _AsgiMessage) -> None:
        socket_out.append(dict(msg))

    await ui({'type': 'websocket', 'path': '/', 'headers': ()}, _recv_socket, _send_socket)
    assert socket_out == [{'type': 'websocket.close', 'code': 1008}]
    with pytest.raises(PerennialDefect, match='unsupported scope type'):
        await ui({'type': 'smtp'}, _recv_life, _send_life)

    # 3. Oversized body returns 413 before reaching core handler.
    body_msgs: Iterator[_AsgiMessage] = iter([{'type': 'http.request', 'body': b'0123456789', 'more_body': False}])
    http_out: list[_AsgiMessage] = []

    async def _recv_big() -> _AsgiMessage:
        return next(body_msgs)

    async def _send_http(msg: _AsgiMessage) -> None:
        http_out.append(dict(msg))

    await ui({'type': 'http', 'method': 'POST', 'path': '/api/x', 'headers': ()}, _recv_big, _send_http)
    assert http_out[0]['status'] == 413
    assert (b'cache-control', b'no-store') in http_out[0]['headers']

    # 4. Normal chunked body passes through and returns 200.
    chunk_msgs: Iterator[_AsgiMessage] = iter([
        {'type': 'http.request', 'body': b'ab', 'more_body': True},
        {'type': 'http.request', 'body': b'cd', 'more_body': False},
    ])
    ok_out: list[_AsgiMessage] = []

    async def _recv_ok() -> _AsgiMessage:
        return next(chunk_msgs)

    async def _send_ok(msg: _AsgiMessage) -> None:
        ok_out.append(dict(msg))

    await ui({'type': 'http', 'method': 'POST', 'path': '/api/x', 'query_string': b'a=1', 'headers': ()}, _recv_ok, _send_ok)
    assert ok_out[0]['status'] == 200
    assert ok_out[1]['body'] == b'ok-handled'


# --- Logging and telemetry tests


@pytest.mark.parametrize(
    ('level_arg', 'expected_level'),
    [
        pytest.param(logging.DEBUG, logging.DEBUG, id='int_debug'),
        pytest.param(logging.WARNING, logging.WARNING, id='int_warning'),
        pytest.param('error', logging.ERROR, id='str_lowercase'),
        pytest.param('INFO', logging.INFO, id='str_uppercase'),
        pytest.param('UNKNOWN_LEVEL', logging.INFO, id='str_unknown_fallback'),
    ],
)
def test_logging_configure_levels_and_refresh(level_arg: int | str, expected_level: int) -> None:
    """`configure_logging` parses int/str levels, configures `perennial` logger, and refreshes core levels."""
    logger = log_mod.configure_logging(level_arg)
    assert logger.name == log_mod.PERENNIAL_LOGGER_NAME
    assert logger.level == expected_level
    log_mod.refresh_core_log_levels()
    log_mod.configure_logging(logging.INFO)


@pytest.mark.parametrize(
    ('outcome', 'expected_label'),
    [
        pytest.param(Sent(run=TaskRunRef[object, object, object](TaskRunId(uuid.uuid4()), 't')), cat_pm.SEND_OK_RESULT, id='label_ok'),
        pytest.param(KeyConflict(TaskRunRef[object, object, object](TaskRunId(uuid.uuid4()), 't')), 'KEY_CONFLICT', id='label_key_conflict'),
        pytest.param(NotSent(RunLimitFull(limit='l', max_open=1, subject=ReasonSubject(call=CallName.SEND, target=None), detail='f')), 'RUN_LIMIT_FULL', id='label_run_limit_full'),
        pytest.param(NotSent(InvalidCall(code=InvalidCallCode.INPUT_REFUSED, field='input', subject=ReasonSubject(call=CallName.SEND, target=None), detail='i')), 'INVALID_CALL', id='label_invalid_call'),
        pytest.param(NotSent(DeployError(code=DeployCode.DATABASE_SCHEMA_OBJECT_MISSING, subject=ReasonSubject(call=CallName.SEND, target=None), detail='d')), 'DEPLOY_ERROR', id='label_deploy_error'),
        pytest.param(NotSent(TransientError(code=TransientCode.DATABASE_UNREACHABLE, subject=ReasonSubject(call=CallName.SEND, target=None), detail='t')), 'TRANSIENT_ERROR', id='label_transient_error'),
    ],
)
def test_telemetry_result_label_mapping(outcome: perennial.sets.KeyedSendOutcome[Any], expected_label: str) -> None:
    """`_result_label` maps every outcome class to the exact metric catalog label."""
    # SAFETY: the test pins the private `_result_label`; no public name reaches it
    assert tel_mod._result_label(outcome) == expected_label  # pyright: ignore[reportPrivateUsage]


def test_telemetry_producer_metrics_records_counters_and_histograms(monkeypatch: pytest.MonkeyPatch) -> None:
    """`ProducerMetrics` creates catalog instruments and records task sends and workflow starts via OTel meter."""
    recorded_counters: list[tuple[str, int, dict[str, str]]] = []
    recorded_hists: list[tuple[str, float, dict[str, str]]] = []

    class _FakeCounter:
        def __init__(self, name: str) -> None:
            self.name = name

        def add(self, n: int, attrs: dict[str, str]) -> None:
            recorded_counters.append((self.name, n, attrs))

    class _FakeHist:
        def __init__(self, name: str) -> None:
            self.name = name

        def record(self, val: float, attrs: dict[str, str]) -> None:
            recorded_hists.append((self.name, val, attrs))

    class _FakeMeter:
        def create_counter(self, name: str, **_kw: object) -> _FakeCounter:
            return _FakeCounter(name)

        def create_histogram(self, name: str, **_kw: object) -> _FakeHist:
            return _FakeHist(name)

    fake_otel_metrics = types.ModuleType('opentelemetry.metrics')
    # SAFETY: `fake_otel_metrics` is a `types.ModuleType` stand-in; the test gives it the `get_meter` member of the OTel metrics module
    fake_otel_metrics.get_meter = lambda _name: _FakeMeter()  # type: ignore[attr-defined]
    installed = tel_mod._load_opentelemetry()  # pyright: ignore[reportPrivateUsage]  # SAFETY: the test gives the recorder a stand-in of one module
    assert isinstance(installed, tel_mod._OpenTelemetryModules)  # pyright: ignore[reportPrivateUsage]  # SAFETY: the test gives the recorder a stand-in of one module
    with_fake_metrics = dataclasses.replace(installed, metrics=fake_otel_metrics)
    monkeypatch.setattr(tel_mod, '_load_opentelemetry', lambda: with_fake_metrics)

    pm = tel_mod.ProducerMetrics()
    # SAFETY: the test pins the private `_enabled`; no public name reaches it flag of the producer metrics
    assert pm._enabled is True  # pyright: ignore[reportPrivateUsage]
    t0 = pm.start_timer()
    pm.record_task_send('charge', 'payments', Sent(run=TaskRunRef[object, object, object](TaskRunId(uuid.uuid4()), 'charge')), t0)
    pm.record_workflow_start('order', Started(run=DurableRunRef[object, object, object](WorkflowRunId(uuid.uuid4()), 'order', 1)), t0)

    assert len(recorded_counters) == 2
    assert recorded_counters[0] == (
        cat_pm.TASK_SENT_NAME,
        1,
        {cat_pm.TASK_ATTRIBUTE: 'charge', cat_pm.QUEUE_ATTRIBUTE: 'payments', cat_pm.RESULT_ATTRIBUTE: cat_pm.SEND_OK_RESULT},
    )
    assert recorded_counters[1] == (
        cat_pm.WORKFLOW_STARTED_NAME,
        1,
        {cat_pm.WORKFLOW_ATTRIBUTE: 'order', cat_pm.RESULT_ATTRIBUTE: cat_pm.SEND_OK_RESULT},
    )
    assert len(recorded_hists) == 2
    assert recorded_hists[0][0] == cat_pm.TASK_SEND_DURATION_NAME
    assert recorded_hists[1][0] == cat_pm.WORKFLOW_START_DURATION_NAME


# --- Worker loader, child_main, and preload_main tests


@pytest.mark.parametrize(
    ('locator', 'expected_attr'),
    [
        pytest.param('_perennial_wloader_mod:APP', 'root_app', id='module_colon_attr'),
        pytest.param('_perennial_wloader_mod:holder.inner', 'nested_app', id='module_colon_nested_attr'),
        pytest.param('_perennial_wloader_mod', 'default_app', id='module_without_colon_uses_app'),
    ],
)
def test_worker_load_app_object_locators(
    monkeypatch: pytest.MonkeyPatch, locator: str, expected_attr: str
) -> None:
    """`load_app_object` resolves `module:attr`, nested dotted attrs, and default `:app`."""
    _install_fake_mod(
        monkeypatch,
        '_perennial_wloader_mod',
        APP='root_app',
        app='default_app',
        holder=types.SimpleNamespace(inner='nested_app'),
    )
    assert load_app_object(locator) == expected_attr


def test_worker_load_app_object_rejects_empty_and_missing() -> None:
    """`load_app_object` raises a `PerennialDefect` on empty locator and `ModuleNotFoundError` on unknown module."""
    with pytest.raises(PerennialDefect, match='empty'):
        load_app_object('')
    with pytest.raises(ModuleNotFoundError):
        load_app_object('_nonexistent_perennial_module_12345:app')


@pytest.mark.parametrize(
    ('argv', 'env_locator', 'expected'),
    [
        pytest.param(['--app', 'm:a', '7', '1234'], None, ('m:a', 7, 1234), id='explicit_app_flag'),
        pytest.param(['--perennial-child', '9', '5678'], 'env:app', ('env:app', 9, 5678), id='env_fallback_and_child_flag'),
        pytest.param(['7'], 'env:app', None, id='missing_worker_pid'),
        pytest.param(['not_int', '123'], 'env:app', None, id='non_int_fd'),
        pytest.param(['-1', '123'], 'env:app', None, id='negative_fd'),
        pytest.param(['4', '0'], 'env:app', None, id='zero_worker_pid'),
    ],
)
def test_child_main_arg_parsing(
    monkeypatch: pytest.MonkeyPatch,
    argv: list[str],
    env_locator: str | None,
    expected: tuple[str | None, int, int] | None,
) -> None:
    """`parse_process_arguments` validates fd, pid, and app locator for the child."""
    if env_locator is None:
        monkeypatch.delenv('PERENNIAL_APP_LOCATOR', raising=False)
    else:
        monkeypatch.setenv('PERENNIAL_APP_LOCATOR', env_locator)
    parsed = parse_process_arguments(argv)
    match expected:
        case None:
            assert isinstance(parsed, BadArguments)
        case (locator, fd, pid):
            assert parsed == ProcessArguments(locator, fd, pid)


def test_child_main_signal_handlers_and_extract_app_parts() -> None:
    """`install_child_signal_handlers` sets `SIGINT=SIG_IGN` and `SIGTERM=no-op`; `extract_app_parts` validates app."""
    prev_int = signal.getsignal(signal.SIGINT)
    prev_term = signal.getsignal(signal.SIGTERM)
    try:
        child_main.install_child_signal_handlers()
        assert signal.getsignal(signal.SIGINT) == signal.SIG_IGN
        term_handler = signal.getsignal(signal.SIGTERM)
        assert callable(term_handler) and term_handler != signal.SIG_IGN
    finally:
        signal.signal(signal.SIGINT, prev_int)
        signal.signal(signal.SIGTERM, prev_term)

    created = AsyncPerennial.create(_sample_defs(), database=Database(url='postgresql://postgres@127.0.0.1:55433/db'))
    assert isinstance(created, Ok)
    defs, worker, codec, handlers, core_client = child_main.extract_app_parts(created.value)
    assert defs is not None and worker is None and codec is None and handlers == [] and core_client.log_format() == 'TEXT'

    json_logs = perennial.Telemetry(logs=perennial.LogFormat.JSON)
    json_async = AsyncPerennial.create(_sample_defs(), database=Database(url='postgresql://postgres@127.0.0.1:55433/db'), telemetry=json_logs)
    json_blocking = perennial.Perennial.create(_sample_defs(), database=Database(url='postgresql://postgres@127.0.0.1:55433/db'), telemetry=json_logs)
    assert isinstance(json_async, Ok) and isinstance(json_blocking, Ok)
    for app in (json_async.value, json_blocking.value):
        assert child_main.extract_app_parts(app)[4].log_format() == 'JSON'

    with pytest.raises(PerennialDefect, match='AsyncPerennial or Perennial'):
        child_main.extract_app_parts(object())


class _RecordedPrctl:
    """A C library whose `prctl` records its arguments and answers `answer`."""

    def __init__(self, answer: int = 0) -> None:
        self.calls: list[tuple[object, ...]] = []
        self.answer = answer

    def prctl(self, *arguments: object) -> int:
        self.calls.append(arguments)
        return self.answer


def _bind_with_prctl_answer(monkeypatch: pytest.MonkeyPatch, answer: int) -> _RecordedPrctl:
    """Runs `_bind_to_worker` of a child whose parent is the worker, with a `prctl` that answers `answer` and an errno of
    EPERM after it."""
    libc = _RecordedPrctl(answer)

    def recorded_library(name: str | None, use_errno: bool) -> _RecordedPrctl:
        assert (name, use_errno) == (None, True)
        return libc

    monkeypatch.setattr(ctypes, 'CDLL', recorded_library)
    monkeypatch.setattr(ctypes, 'get_errno', lambda: errno_module.EPERM)
    monkeypatch.setattr(sys, 'platform', 'linux')
    monkeypatch.setattr(os, 'getppid', lambda: 4242)
    preload_main._bind_to_worker(4242)  # pyright: ignore[reportPrivateUsage]  # SAFETY: the test pins a private function; no public name reaches it
    return libc


def test_preload_main_a_refused_death_signal_is_one_warn_line_and_the_child_goes_on(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """A kernel or a sandbox can refuse the parent-death signal: the child does not end, so no child of such a host
    crash-loops, and it logs one WARN line with the errno and its other guards."""
    with caplog.at_level(logging.WARNING, logger='perennial'):
        libc = _bind_with_prctl_answer(monkeypatch, -1)

    assert len(libc.calls) == 1, libc.calls
    lines = [record for record in caplog.records if record.name == 'perennial']
    assert len(lines) == 1, caplog.records
    assert lines[0].levelno == logging.WARNING
    message = lines[0].getMessage()
    assert os.strerror(errno_module.EPERM) in message and 'worker pid=4242' in message, message
    assert 'end of its socket' in message, message


def test_preload_main_a_set_death_signal_logs_nothing(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    with caplog.at_level(logging.WARNING, logger='perennial'):
        _bind_with_prctl_answer(monkeypatch, 0)

    assert [record for record in caplog.records if record.name == 'perennial'] == []


def test_preload_main_prctl_passes_the_four_values_that_the_c_library_reads(monkeypatch: pytest.MonkeyPatch) -> None:
    """`prctl` is variadic, and the C library can read four `unsigned long` values after the option for every option:
    both calls of the preload process pass the option as a C `int` and four values, none narrower than `unsigned long`."""
    libc = _RecordedPrctl()

    def recorded_library(name: str | None, use_errno: bool) -> _RecordedPrctl:
        assert (name, use_errno) == (None, True)
        return libc

    monkeypatch.setattr(ctypes, 'CDLL', recorded_library)
    monkeypatch.setattr(sys, 'platform', 'linux')
    preload_main._set_process_name('perennial-fork')  # pyright: ignore[reportPrivateUsage]  # SAFETY: the test pins a private function; no public name reaches it
    monkeypatch.setattr(os, 'getppid', lambda: 4242)
    preload_main._bind_to_worker(4242)  # pyright: ignore[reportPrivateUsage]  # SAFETY: the test pins a private function; no public name reaches it

    assert len(libc.calls) == 2, libc.calls
    for arguments in libc.calls:
        assert len(arguments) == 5, arguments
        option, value, *unused = arguments
        assert isinstance(option, ctypes.c_int), arguments
        assert isinstance(value, (ctypes.c_ulong, ctypes.c_char_p)), arguments
        assert all(isinstance(each, ctypes.c_ulong) and each.value == 0 for each in unused), arguments
    (_, name, *_), (_, death_signal, *_) = libc.calls
    assert isinstance(name, ctypes.c_char_p) and name.value == b'perennial-fork', libc.calls
    assert isinstance(death_signal, ctypes.c_ulong) and death_signal.value == signal.SIGKILL, libc.calls


def test_preload_main_scm_rights_recv_spawn_request() -> None:
    """`preload_main._recv_spawn_request` receives a passed FD via SCM_RIGHTS, handles EOF, and rejects bad byte."""
    s_parent, s_child = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
    pipe_r, pipe_w = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        fd_arr = array.array('i', [pipe_r.fileno()])
        s_parent.sendmsg([b'\x53'], [(socket.SOL_SOCKET, socket.SCM_RIGHTS, fd_arr)])
        got_fd = preload_main._recv_spawn_request(s_child, 0x53)  # pyright: ignore[reportPrivateUsage]  # SAFETY: the test pins a private function; no public name reaches it
        assert isinstance(got_fd, preload_main.SpawnRequest) and got_fd.child_fd >= 0
        import os

        os.close(got_fd.child_fd)

        # Wrong marker byte answers `BadParentFrame`.
        s_parent.sendmsg([b'\x99'], [(socket.SOL_SOCKET, socket.SCM_RIGHTS, fd_arr)])
        bad = preload_main._recv_spawn_request(s_child, 0x53)  # pyright: ignore[reportPrivateUsage]  # SAFETY: the test pins a private function; no public name reaches it
        assert isinstance(bad, preload_main.BadParentFrame) and 'unexpected spawn request byte' in bad.cause

        # Closed peer answers `ParentClosed` (EOF).
        s_parent.close()
        assert isinstance(preload_main._recv_spawn_request(s_child, 0x53), preload_main.ParentClosed)  # pyright: ignore[reportPrivateUsage]  # SAFETY: the test pins a private function; no public name reaches it
    finally:
        s_parent.close()
        s_child.close()
        pipe_r.close()
        pipe_w.close()


# --- caller_tx driver adapter unit tests


@pytest.mark.parametrize(
    ('sql', 'expected'),
    [
        pytest.param('SELECT $1, $2', 'SELECT %(p1)s, %(p2)s', id='basic_params'),
        pytest.param("SELECT $10 FROM t WHERE x LIKE '%foo%' AND id = $1", "SELECT %(p10)s FROM t WHERE x LIKE '%%foo%%' AND id = %(p1)s", id='double_digit_and_percent_escape'),
        pytest.param('SELECT 1', 'SELECT 1', id='no_params'),
    ],
)
def test_caller_tx_translate_dollar_to_psycopg(sql: str, expected: str) -> None:
    """`_translate_dollar_to_psycopg` converts `$N` placeholders and escapes literal `%`."""
    # SAFETY: the test pins the private `_translate_dollar_to_psycopg`; no public name reaches it
    assert tx_mod._translate_dollar_to_psycopg(sql) == expected  # pyright: ignore[reportPrivateUsage]


def test_caller_tx_normalize_rows_converts_aware_datetimes_to_utc() -> None:
    """`_normalize_rows` converts aware datetimes to UTC, preserves naive datetimes, and handles nested lists."""
    plus2 = datetime(2026, 6, 15, 14, 0, tzinfo=timezone(timedelta(hours=2)))
    naive = datetime(2026, 6, 15, 12, 0)
    # SAFETY: the test pins the private `_normalize_rows`; no public name reaches it
    rows = tx_mod._normalize_rows([[plus2, naive, [plus2], 42, 'ok']])  # pyright: ignore[reportPrivateUsage]
    assert rows[0][0] == datetime(2026, 6, 15, 12, 0, tzinfo=timezone.utc)
    # SAFETY: the row cell was asserted equal to an aware `datetime` on the line above, so `tzinfo` exists
    assert rows[0][0].tzinfo is timezone.utc  # type: ignore[union-attr]
    assert rows[0][1] == naive
    assert rows[0][2] == [datetime(2026, 6, 15, 12, 0, tzinfo=timezone.utc)]
    assert rows[0][3:] == [42, 'ok']


@pytest.mark.parametrize(
    ('exc_factory', 'exp_state', 'exp_lost'),
    [
        pytest.param(lambda: type('PgErr', (Exception,), {'sqlstate': '23505'})(), '23505', False, id='sqlstate_unique_violation'),
        pytest.param(lambda: type('PgConnErr', (Exception,), {'pgcode': '08006'})(), '08006', True, id='pgcode_connection_failure'),
        pytest.param(lambda: type('Wrapper', (Exception,), {'orig': type('Inner', (Exception,), {'sqlstate': '40001'})()})(), '40001', False, id='wrapped_orig_serialization'),
        pytest.param(lambda: type('OperationalError', (Exception,), {})(), None, True, id='operational_error_name_hint'),
        pytest.param(lambda: TimeoutError(), None, True, id='statement_past_the_command_timeout_of_asyncpg'),
        pytest.param(lambda: ConnectionAbortedError(), None, True, id='error_of_the_socket'),
        pytest.param(lambda: ValueError('plain'), None, False, id='plain_value_error'),
    ],
)
def test_caller_tx_extract_sqlstate(exc_factory: Callable[[], BaseException], exp_state: str | None, exp_lost: bool) -> None:
    """`_extract_sqlstate` reads `sqlstate`, `pgcode`, `.orig`, and connection-loss class hints."""
    # SAFETY: the test pins the private `_extract_sqlstate`; no public name reaches it
    assert tx_mod._extract_sqlstate(exc_factory(), object()) == (exp_state, exp_lost)  # pyright: ignore[reportPrivateUsage]


@dataclasses.dataclass
class _AsyncpgConnection:
    """The closed mark of an asyncpg connection."""

    over: bool

    def is_closed(self) -> bool:
        return self.over


@dataclasses.dataclass
class _PsycopgConnection:
    """The closed mark of a psycopg connection."""

    closed: bool


@pytest.mark.parametrize('name', ['InterfaceError', 'OperationalError'])
@pytest.mark.parametrize(
    ('connection', 'lost'),
    [
        pytest.param(_AsyncpgConnection(over=False), False, id='asyncpg_open'),
        pytest.param(_AsyncpgConnection(over=True), True, id='asyncpg_closed'),
        pytest.param(_PsycopgConnection(closed=False), False, id='psycopg_open'),
        pytest.param(_PsycopgConnection(closed=True), True, id='psycopg_closed'),
        pytest.param(object(), True, id='no_closed_mark'),
    ],
)
# SAFETY: the parameter list holds connections of two drivers and an object with no closed mark: the helper reads any of them
def test_a_driver_error_on_an_open_connection_is_no_lost_connection(name: str, connection: object, lost: bool) -> None:
    error: BaseException = type(name, (Exception,), {})('another operation is in progress')
    # SAFETY: the test pins the private `_extract_sqlstate`; no public name reaches it
    assert tx_mod._extract_sqlstate(error, connection) == (None, lost)  # pyright: ignore[reportPrivateUsage]


@pytest.mark.parametrize('invalidated', [False, True])
def test_sqlalchemy_says_if_its_driver_lost_the_connection(invalidated: bool) -> None:
    driver_error = type('InterfaceError', (Exception,), {})('another operation is in progress')
    error: BaseException = type('InterfaceError', (Exception,), {'orig': driver_error, 'connection_invalidated': invalidated})()
    # SAFETY: the test pins the private `_extract_sqlstate`; no public name reaches it
    assert tx_mod._extract_sqlstate(error, object()) == (None, invalidated)  # pyright: ignore[reportPrivateUsage]


class _TimeoutOfAnotherLibrary(BaseException):
    """As gevent has it: an exception that ends the wait of its own code, and no failure of a statement."""


def test_an_exception_of_another_library_that_ends_the_wait_is_no_failed_statement() -> None:
    class _Connection:
        # SAFETY: the stand-in of a driver connection takes the parameters of any statement and reads none of them
        def execute(self, sql: str, params: object) -> object:
            _ = (sql, params)
            raise _TimeoutOfAnotherLibrary

    run = tx_mod.make_blocking_driver_runner(_Connection())
    with pytest.raises(_TimeoutOfAnotherLibrary):
        run({'sql': 'SELECT 1', 'named_sql': 'SELECT 1', 'parameters': [], 'shape': 'NO_ROWS'})


@pytest.mark.parametrize(
    ('status', 'expected'),
    [
        pytest.param(3, 3, id='int_positive'),
        pytest.param('INSERT 0 1', 1, id='tag_insert'),
        pytest.param('UPDATE 12', 12, id='tag_update'),
    ],
)
# SAFETY: the parameter list holds an int and command-tag strings: the helper reads a driver status of any of these types
def test_caller_tx_extract_affected_from_status(status: object, expected: int) -> None:
    """`_extract_affected_from_status` extracts affected row counts from ints and command status tags."""
    # SAFETY: the test pins the private `_extract_affected_from_status`; no public name reaches it
    assert tx_mod._extract_affected_from_status(status) == expected  # pyright: ignore[reportPrivateUsage]


@pytest.mark.parametrize('status', [pytest.param(-1, id='int_negative'), pytest.param('SELECT', id='tag_no_count'), pytest.param(None, id='none')])
def test_caller_tx_extract_affected_from_status_refuses_a_status_that_names_no_count(status: object) -> None:  # SAFETY: the parametrized cases give statuses of different types: a number, a text and `None`
    with pytest.raises(PerennialDefect, match='affected row count'):
        tx_mod._extract_affected_from_status(status)  # pyright: ignore[reportPrivateUsage]  # SAFETY: the test pins a private name of the library; no public name exposes it


@pytest.mark.asyncio
async def test_caller_tx_generic_async_and_blocking_runners() -> None:
    """Async and blocking statement runners return structured `ok`, `rows`, `affected`, and error dicts."""

    class _FakeCursor:
        rowcount = 2

        def fetchall(self) -> list[list[object]]:
            return [[1, 'a']]

    asked: list[tuple[str, Sequence[object]]] = []

    class _FakeSyncConn:
        def execute(self, sql: str, params: Sequence[object], /) -> _FakeCursor:
            asked.append((sql, params))
            if 'FAIL' in sql:
                err = RuntimeError('boom')
                # SAFETY: a driver error carries `sqlstate`; the test sets it on a plain `RuntimeError` to imitate one
                err.sqlstate = '23505'  # type: ignore[attr-defined]
                raise err
            return _FakeCursor()

    class _FakeAsyncConn:
        async def execute(self, sql: str, params: Sequence[object], /) -> _FakeCursor:
            asked.append((sql, params))
            if 'FAIL' in sql:
                err = RuntimeError('boom')
                # SAFETY: a driver error carries `sqlstate`; the test sets it on a plain `RuntimeError` to imitate one
                err.sqlstate = '40001'  # type: ignore[attr-defined]
                raise err
            return _FakeCursor()

    sync_run = tx_mod.make_blocking_driver_runner(_FakeSyncConn())
    assert sync_run({'sql': 'UPDATE t', 'named_sql': 'UPDATE t', 'parameters': [], 'shape': 'NO_ROWS'}) == {'ok': True, 'affected': 2}
    assert sync_run({'sql': 'SELECT 1', 'named_sql': 'SELECT 1', 'parameters': [], 'shape': 'ROWS'}) == {'ok': True, 'rows': [[1, 'a']]}
    fail_sync = sync_run({'sql': 'FAIL', 'named_sql': 'FAIL', 'parameters': [], 'shape': 'ROWS'})
    assert fail_sync['ok'] is False and fail_sync['sqlstate'] == '23505'

    async_run = tx_mod.make_async_driver_runner(_FakeAsyncConn())
    assert await async_run({'sql': 'UPDATE t', 'named_sql': 'UPDATE t', 'parameters': [], 'shape': 'NO_ROWS'}) == {'ok': True, 'affected': 2}
    assert await async_run({'sql': 'SELECT 1', 'named_sql': 'SELECT 1', 'parameters': [], 'shape': 'ROWS'}) == {'ok': True, 'rows': [[1, 'a']]}
    fail_async = await async_run({'sql': 'FAIL', 'named_sql': 'FAIL', 'parameters': [], 'shape': 'ROWS'})
    assert fail_async['ok'] is False and fail_async['sqlstate'] == '40001'

    asked.clear()
    two_parameters = {'sql': 'SELECT $1, $2', 'named_sql': 'SELECT :p1, :p2', 'parameters': [('INT4', 1), ('TEXT', 'b')], 'shape': 'ROWS'}
    assert sync_run(dict(two_parameters))['ok'] is True
    assert (await async_run(dict(two_parameters)))['ok'] is True
    assert [(sql, list(params)) for sql, params in asked] == [('SELECT $1, $2', [1, 'b'])] * 2


def test_cli_usage_errors_exit_with_usage_invalid_never_2_or_4() -> None:
    """An unknown option or a missing argument ends with 64 (`USAGE_INVALID`), not 2 (`WORKER_CONFIG_MISSING`) or 4."""
    assert cli_mod.EXIT_USAGE_INVALID == 64
    assert cli_mod.main(['worker', '--no-such-option', 'm:a']) == 64
    assert cli_mod.main(['worker']) == 64
