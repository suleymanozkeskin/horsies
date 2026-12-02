"""Fault Rows L47 and L48 (Python, Rust, TypeScript): transactional ``send_in`` and ``rerun_task_in`` under connection resets.

Each ``(cell, client, driver)`` has its own manifest row ID, pytest test, per-driver uncommitted
control (for L48), and independent ``RowRecord`` across all six supported driver adapters:
- Python: ``psycopg``, ``sqlalchemy``
- Rust: ``sqlx``, ``tokio-postgres``
- TypeScript: ``pg``, ``postgres-js``

Cells covered per driver:
- ``L47-*`` (``send-in/conn-lost-before-commit``):
  Writes an app row (``fault_send_in_orders``) and calls ``send_in`` in one caller transaction over
  Toxiproxy ``producer-pg``, verifies ``CommandNotRecorded`` and ``0`` orders while the transaction
  is open, then injects Toxiproxy ``upstream`` ``reset_peer`` so ``COMMIT`` fails with a PostgreSQL
  connection error before reaching the server. Proves atomic rollback (``0`` orders,
  ``CommandNotRecorded``, ``0`` tasks), then retries the full business transaction with the same key
  and verifies atomic commit, single execution, exact result, and keyed replay.
- ``L48-send-in-*`` (``send-in/lost-commit-reply``):
  Injects Toxiproxy ``downstream`` ``reset_peer`` on ``COMMIT`` so PostgreSQL commits durably while
  the caller's ``COMMIT`` raises a connection error (Toxiproxy exposes no hit counter; firing on
  the ``COMMIT`` reply is proven indirectly by the active downstream toxic read-back, connection
  error specifically on ``COMMIT``, and the pre-retry committed order row). Waits for backend exit,
  recovers ``CommandApplied(TaskEnqueued)`` via ``parse_command_id`` + ``command_result``, retries
  the keyed transaction to prove ``TaskKeyReplayed`` with one task per key, and runs a paired
  per-driver uncommitted control (``upstream`` ``reset_peer``) returning ``CommandNotRecorded``.
- ``L48-rerun-in-*`` (``rerun-in-caller-tx/lost-commit-reply``):
  Seeds a failed source task with ``retain_rerun_input_default=True``, injects ``downstream``
  ``reset_peer`` on ``COMMIT`` after ``rerun_task_in``, waits for backend exit, recovers
  ``CommandApplied(RerunEnqueued)`` via ``parse_rerun_command_id`` + ``command_result``, retries
  with the same key to prove ``RerunKeyReplayed`` (2 tasks total: source + rerun) and rerun
  completion, plus a paired per-driver uncommitted control returning ``CommandNotRecorded``.
"""

from __future__ import annotations

import asyncio
import json
import time
import urllib.parse
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final, Literal
from uuid import UUID

import psycopg
import pytest
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncConnection, create_async_engine
from sqlalchemy.pool import NullPool

from horsies import (
    AppTransaction,
    CommandApplied,
    CommandNotRecorded,
    Err,
    Horsies,
    Ok,
    Queued,
    RerunCommand,
    RerunEnqueued,
    RerunEnqueuePolicy,
    RerunKeyReplayed,
    Result,
    SameAsHorsiesDatabase,
    Succeeded,
    TaskError,
    TaskEnqueued,
    TaskKeyReplayed,
    is_ok,
)

from faults.tier1.app import instance
from faults.tier1.app.config import build_app_config
from faults.tier1.harness.db import count_send_in_orders, wait_app_backends_gone
from faults.tier1.harness.invariants import ExitExpectation
from faults.tier1.harness.public_api import (
    MonitoringReadError,
    list_task_ids_by_name,
    wait_task_detail,
    wait_task_handle_detail,
)
from faults.tier1.harness.report import RowRecord
from faults.tier1.harness.toxiproxy import StreamDirection
from faults.tier1.harness.verdicts import (
    L37Client,
    L47Observation,
    L48RerunInObservation,
    L48SendInObservation,
    decide_l47_verdict,
    decide_l48_rerun_in_verdict,
    decide_l48_send_in_verdict,
)
from faults.tier1.tests.conftest import FaultEnv
from faults.tier1.tests.test_l37_client_workers import (
    CTL_DEFAULT_TIMEOUT_S,
    CTL_WAIT_TASKS_OVERHEAD_S,
    ClientSpec,
    _build_client_spec,
    _derive_client_db_url,
    _finalize_client_row,
    _prepare_client_environment,
    _start_client_worker_ready,
    _stop_client_helper,
)

DriverName = Literal['psycopg', 'sqlalchemy']
ClientDriverName = Literal['sqlx', 'tokio-postgres', 'pg', 'postgres-js']

APP_DB_NAME: Final = 'core'
TASK_TERMINAL_TIMEOUT_S: Final = 30.0
BACKEND_GONE_TIMEOUT_S: Final = 10.0
CTL_TX_OPEN_TIMEOUT_S: Final = 30.0
CTL_TX_TIMEOUT_S: Final = 60.0
RESET_PEER_IMMEDIATE_TIMEOUT_MS: Final = 0
RESET_TOXICITY: Final = 1.0
RERUN_RESULT_WAIT_MS: Final = 5_000
RERUN_RETENTION_DAYS: Final = 30
RERUN_RESERVATION_HOURS: Final = 24
RERUN_SEED_ERROR_CODE: Final = 'L48_SEED_FAILURE'
PG_CONNECTION_SQLSTATE_PREFIX: Final = '08'

CALLER_TX_ERRORS: Final[tuple[type[BaseException], ...]] = (
    psycopg.Error,
    SQLAlchemyError,
    OSError,
    TimeoutError,
)
_OPERATIONAL_ERRORS: Final[tuple[type[BaseException], ...]] = (
    MonitoringReadError,
    psycopg.Error,
    SQLAlchemyError,
    OSError,
    TimeoutError,
    RuntimeError,
    json.JSONDecodeError,
)


@dataclass(frozen=True, slots=True)
class _CommitOutcome:
    """Result of executing a caller transaction whose ``COMMIT`` is isolated in its own try/except."""

    committed: bool
    commit_error_class: str | None
    commit_connection_error: bool
    commit_error_detail: str | None


def _with_application_name(db_url: str, application_name: str) -> str:
    parsed = urllib.parse.urlsplit(db_url)
    params = urllib.parse.parse_qsl(parsed.query, keep_blank_values=True)
    updated = [(k, v) for k, v in params if k != 'application_name']
    updated.append(('application_name', application_name))
    return urllib.parse.urlunsplit(
        (parsed.scheme, parsed.netloc, parsed.path, urllib.parse.urlencode(updated), parsed.fragment),
    )


def _to_sqlalchemy_psycopg_url(db_url: str) -> str:
    if db_url.startswith('postgresql+psycopg://'):
        return db_url
    if db_url.startswith('postgresql://'):
        return 'postgresql+psycopg://' + db_url[len('postgresql://') :]
    if db_url.startswith('postgres://'):
        return 'postgresql+psycopg://' + db_url[len('postgres://') :]
    raise ValueError(f'Unsupported PostgreSQL URL scheme for SQLAlchemy psycopg driver: {db_url!r}')


def is_pg_connection_commit_error(exc: BaseException) -> bool:
    """Return True iff ``exc`` represents a PostgreSQL/transport connection error on ``COMMIT``. Pure.

    Unwraps SQLAlchemy ``DBAPIError.orig`` when present and rejects SQL-level errors such as
    ``IntegrityError`` (23505), ``ProgrammingError`` (42601), or ``DataError`` (22P02).
    """
    candidates: list[BaseException] = [exc]
    orig = getattr(exc, 'orig', None)
    if isinstance(orig, BaseException):
        candidates.append(orig)
    cause = exc.__cause__
    if isinstance(cause, BaseException):
        candidates.append(cause)

    for err in candidates:
        if isinstance(err, (psycopg.IntegrityError, psycopg.ProgrammingError, psycopg.DataError)):
            return False
    for err in candidates:
        sqlstate = getattr(err, 'sqlstate', None) or getattr(err, 'pgcode', None)
        if isinstance(sqlstate, str) and sqlstate.startswith(PG_CONNECTION_SQLSTATE_PREFIX):
            return True
        if isinstance(
            err,
            (
                psycopg.OperationalError,
                psycopg.InterfaceError,
                ConnectionError,
                BrokenPipeError,
                TimeoutError,
                OSError,
            ),
        ):
            return True
    return False


async def _run_caller_tx_with_isolated_commit(
    driver: DriverName,
    *,
    proxy_db_url: str,
    application_name: str,
    opened_app_names: list[str],
    body: Callable[[psycopg.AsyncConnection[Any] | AsyncConnection], Awaitable[None]],
) -> _CommitOutcome:
    """Run ``body`` inside a 1-connection transaction and isolate ONLY ``COMMIT`` in its own try/except.

    Any exception raised during connect, begin, or ``body`` propagates out immediately (never
    misclassified as a ``COMMIT`` fault). Only exceptions raised by ``COMMIT`` itself are captured
    and classified by ``is_pg_connection_commit_error``.
    """
    conn_url = _with_application_name(proxy_db_url, application_name)
    opened_app_names.append(application_name)

    if driver == 'psycopg':
        conn = await psycopg.AsyncConnection.connect(conn_url)
        tx_entered = False
        commit_attempted = False
        try:
            tx = conn.transaction()
            await tx.__aenter__()
            tx_entered = True
            await body(conn)
            commit_attempted = True
            try:
                await tx.__aexit__(None, None, None)
            except CALLER_TX_ERRORS as exc:
                return _CommitOutcome(
                    committed=False,
                    commit_error_class=type(exc).__name__,
                    commit_connection_error=is_pg_connection_commit_error(exc),
                    commit_error_detail=f'{type(exc).__name__}: {exc}',
                )
            return _CommitOutcome(
                committed=True,
                commit_error_class=None,
                commit_connection_error=False,
                commit_error_detail=None,
            )
        finally:
            if tx_entered and not commit_attempted:
                try:
                    await conn.rollback()
                except CALLER_TX_ERRORS:
                    pass
            try:
                await conn.close()
            except CALLER_TX_ERRORS:
                pass

    if driver == 'sqlalchemy':
        engine = create_async_engine(_to_sqlalchemy_psycopg_url(conn_url), poolclass=NullPool)
        try:
            conn = await engine.connect()
            tx = None
            commit_attempted = False
            try:
                tx = await conn.begin()
                await body(conn)
                commit_attempted = True
                try:
                    await tx.commit()
                except CALLER_TX_ERRORS as exc:
                    return _CommitOutcome(
                        committed=False,
                        commit_error_class=type(exc).__name__,
                        commit_connection_error=is_pg_connection_commit_error(exc),
                        commit_error_detail=f'{type(exc).__name__}: {exc}',
                    )
                return _CommitOutcome(
                    committed=True,
                    commit_error_class=None,
                    commit_connection_error=False,
                    commit_error_detail=None,
                )
            finally:
                if tx is not None and not commit_attempted:
                    try:
                        await tx.rollback()
                    except CALLER_TX_ERRORS:
                        pass
                try:
                    await conn.close()
                except CALLER_TX_ERRORS:
                    pass
        finally:
            try:
                await engine.dispose()
            except CALLER_TX_ERRORS:
                pass

    raise ValueError(f'Unsupported driver {driver!r}')


async def _insert_order_row(
    conn: psycopg.AsyncConnection[Any] | AsyncConnection,
    *,
    order_key: str,
    on_conflict_do_nothing: bool = False,
) -> None:
    suffix = ' ON CONFLICT (order_key) DO NOTHING' if on_conflict_do_nothing else ''
    if isinstance(conn, psycopg.AsyncConnection):
        await conn.execute(
            f'INSERT INTO fault_send_in_orders (order_key) VALUES (%s){suffix}',
            (order_key,),
        )
    else:
        await conn.execute(
            text(f'INSERT INTO fault_send_in_orders (order_key) VALUES (:order_key){suffix}'),
            {'order_key': order_key},
        )


def _restore_producer_proxy_checked(fault_env: FaultEnv, cleanup_errors: list[str], *, label: str) -> None:
    """Clear toxics, re-enable ``producer-pg``, and verify via read-back."""
    try:
        fault_env.toxiproxy.clear_toxics('producer-pg')
        fault_env.toxiproxy.set_enabled('producer-pg', True)
        proxy = fault_env.toxiproxy.get_proxy('producer-pg')
        if not bool(proxy.get('enabled', False)) or proxy.get('toxics'):
            cleanup_errors.append(
                f'{label}: producer-pg read-back not clean after restore: '
                f'enabled={proxy.get("enabled")}, toxics={proxy.get("toxics")}',
            )
    except _OPERATIONAL_ERRORS as exc:
        cleanup_errors.append(f'{label}: producer-pg restore failed: {type(exc).__name__}: {exc}')


def _install_reset_peer_proven(
    fault_env: FaultEnv,
    *,
    toxic_name: str,
    stream: StreamDirection,
) -> bool:
    """Install Toxiproxy ``reset_peer`` on ``producer-pg`` for ``stream`` and verify via read-back."""
    fault_env.toxiproxy.add_reset_peer(
        'producer-pg',
        timeout_ms=RESET_PEER_IMMEDIATE_TIMEOUT_MS,
        stream=stream,
        name=toxic_name,
        toxicity=RESET_TOXICITY,
    )
    proxy = fault_env.toxiproxy.get_proxy('producer-pg')
    return any(
        t.get('name') == toxic_name
        and t.get('type') == 'reset_peer'
        and t.get('stream') == stream
        for t in proxy.get('toxics', [])
    )


async def _verify_all_opened_backends_gone(
    fault_env: FaultEnv,
    opened_app_names: list[str],
    cleanup_errors: list[str],
    *,
    label: str,
) -> None:
    """Verify every caller connection opened during the row has disappeared from ``pg_stat_activity``."""
    for app_name in dict.fromkeys(opened_app_names):
        try:
            gone = await asyncio.to_thread(
                wait_app_backends_gone,
                fault_env.direct_db_url,
                application_name=app_name,
                timeout_s=BACKEND_GONE_TIMEOUT_S,
            )
            if not gone:
                cleanup_errors.append(f'{label}: leftover backend still active for {app_name!r}')
        except _OPERATIONAL_ERRORS as exc:
            cleanup_errors.append(
                f'{label}: backend cleanup check failed for {app_name!r}: {type(exc).__name__}: {exc}',
            )


async def _build_send_in_app(
    fault_env: FaultEnv,
    *,
    retain_rerun_input_default: bool = False,
) -> Horsies:
    """Build a dedicated caller ``Horsies`` app pointed at direct DB with ``app_databases``."""
    cfg = build_app_config(
        db_url=fault_env.direct_db_url,
        session_db_url=fault_env.direct_db_url,
        app_databases={APP_DB_NAME: SameAsHorsiesDatabase()},
        retain_rerun_input_default=retain_rerun_input_default,
    )
    caller_app = Horsies(cfg)
    schema = await caller_app.install_schema_async()
    if not is_ok(schema):
        raise RuntimeError(f'Failed to initialize caller app broker handle: {schema!r}')
    return caller_app


# ---------------------------------------------------------------------------
# L47: send-in/conn-lost-before-commit (per driver)
# ---------------------------------------------------------------------------


async def _run_l47_driver_row(
    fault_env: FaultEnv,
    *,
    row_id: str,
    driver: DriverName,
) -> None:
    started = time.monotonic()
    run_id = fault_env.new_run_id(f'l47_{driver[:3]}')
    tracked_task_ids: list[str] = []
    opened_app_names: list[str] = []
    cleanup_errors: list[str] = []
    setup_error: str | None = None
    post_fault_error: str | None = None
    caller_app: Horsies | None = None

    send_in_queued = False
    open_tx_command_not_recorded = False
    open_tx_order_count: int | None = None
    upstream_reset_toxic_active = False
    commit_connection_error = False
    commit_error_class: str | None = None
    backend_gone_after_drop = False
    command_id_parsed = False
    post_drop_order_count: int | None = None
    post_drop_command_not_recorded = False
    post_drop_task_count: int | None = None
    retry_send_in_queued = False
    retry_committed = False
    retry_operational_error: str | None = None
    retry_order_count: int | None = None
    retry_command_enqueued = False
    retry_task_count: int | None = None
    retry_task_completed = False
    retry_task_result_exact = False
    retry_task_attempts = 0
    replay_returned_same_id = False

    try:
        try:
            await fault_env.start_worker_ready()
            caller_app = await _build_send_in_app(fault_env, retain_rerun_input_default=False)

            @caller_app.task(name='fault_l47_send_in_echo')
            def l47_task(*, label: str) -> Result[str, TaskError]:
                return Ok(f'l47_ok:{label}')
        except _OPERATIONAL_ERRORS as exc:
            setup_error = f'{type(exc).__name__}: {exc}'

        if setup_error is None:
            assert caller_app is not None
            try:
                order_key = f'l47_{driver}_{run_id}'
                idem_key = f'l47_key_{driver}_{run_id}'
                label = f'l47_{driver}_{run_id}'
                expected_value = f'l47_ok:{label}'
                app_name = f'fault_l47_{driver}_{run_id[-8:]}'
                toxic_name = f'l47_up_rst_{driver}'
                before_ids = set(
                    await list_task_ids_by_name(instance.app, task_name='fault_l47_send_in_echo'),
                )
                cmd_text = ''

                async def _attempt1_body(conn: psycopg.AsyncConnection[Any] | AsyncConnection) -> None:
                    nonlocal send_in_queued, open_tx_command_not_recorded, open_tx_order_count
                    nonlocal upstream_reset_toxic_active, cmd_text
                    await _insert_order_row(conn, order_key=order_key)
                    queued_res = await l47_task.with_options(
                        idempotency_key=idem_key,
                    ).send_in_async(
                        AppTransaction(conn, database=APP_DB_NAME),
                        label=label,
                    )
                    if is_ok(queued_res) and isinstance(queued_res.ok_value, Queued):
                        send_in_queued = True
                        cmd_id = queued_res.ok_value.command_id
                        cmd_text = str(cmd_id)
                        open_res = await caller_app.command_result_async(cmd_id)
                        open_tx_command_not_recorded = open_res == Ok(CommandNotRecorded())
                        open_tx_order_count = await asyncio.to_thread(
                            count_send_in_orders,
                            fault_env.direct_db_url,
                            order_key=order_key,
                        )
                    fault_env.mark_fault_injected(
                        f'{row_id} upstream reset_peer before COMMIT',
                    )
                    upstream_reset_toxic_active = await asyncio.to_thread(
                        _install_reset_peer_proven,
                        fault_env,
                        toxic_name=toxic_name,
                        stream='upstream',
                    )

                try:
                    outcome1 = await _run_caller_tx_with_isolated_commit(
                        driver,
                        proxy_db_url=fault_env.producer_proxy_db_url,
                        application_name=app_name,
                        opened_app_names=opened_app_names,
                        body=_attempt1_body,
                    )
                    commit_connection_error = outcome1.commit_connection_error
                    commit_error_class = outcome1.commit_error_class
                finally:
                    await asyncio.to_thread(
                        _restore_producer_proxy_checked,
                        fault_env,
                        cleanup_errors,
                        label=f'{row_id} after upstream RST',
                    )

                backend_gone_after_drop = await asyncio.to_thread(
                    wait_app_backends_gone,
                    fault_env.direct_db_url,
                    application_name=app_name,
                    timeout_s=BACKEND_GONE_TIMEOUT_S,
                )

                parsed_res = l47_task.parse_command_id(cmd_text) if cmd_text else None
                command_id_parsed = parsed_res is not None and is_ok(parsed_res)
                post_drop_order_count = await asyncio.to_thread(
                    count_send_in_orders,
                    fault_env.direct_db_url,
                    order_key=order_key,
                )
                if parsed_res is not None and is_ok(parsed_res):
                    after_drop_res = await caller_app.command_result_async(parsed_res.ok_value)
                    post_drop_command_not_recorded = after_drop_res == Ok(CommandNotRecorded())
                after_drop_ids = set(
                    await list_task_ids_by_name(instance.app, task_name='fault_l47_send_in_echo'),
                )
                post_drop_task_count = len(after_drop_ids - before_ids)

                # Retry the full business transaction with the exact same order_key and idem_key.
                retry_cmd_text = ''
                retry_app_name = f'fault_l47_retry_{driver}_{run_id[-8:]}'

                async def _retry_body(conn: psycopg.AsyncConnection[Any] | AsyncConnection) -> None:
                    nonlocal retry_send_in_queued, retry_cmd_text
                    await _insert_order_row(conn, order_key=order_key)
                    retry_res = await l47_task.with_options(
                        idempotency_key=idem_key,
                    ).send_in_async(
                        AppTransaction(conn, database=APP_DB_NAME),
                        label=label,
                    )
                    if is_ok(retry_res) and isinstance(retry_res.ok_value, Queued):
                        retry_send_in_queued = True
                        retry_cmd_text = str(retry_res.ok_value.command_id)

                try:
                    retry_outcome = await _run_caller_tx_with_isolated_commit(
                        driver,
                        proxy_db_url=fault_env.producer_proxy_db_url,
                        application_name=retry_app_name,
                        opened_app_names=opened_app_names,
                        body=_retry_body,
                    )
                    retry_committed = retry_outcome.committed
                    if not retry_outcome.committed and retry_outcome.commit_connection_error:
                        retry_operational_error = retry_outcome.commit_error_detail
                except CALLER_TX_ERRORS as exc:
                    if is_pg_connection_commit_error(exc):
                        retry_operational_error = f'{type(exc).__name__}: {exc}'
                    else:
                        retry_committed = False

                retry_order_count = await asyncio.to_thread(
                    count_send_in_orders,
                    fault_env.direct_db_url,
                    order_key=order_key,
                )
                enqueued_handle = None
                if retry_cmd_text and retry_operational_error is None:
                    retry_parsed = l47_task.parse_command_id(retry_cmd_text)
                    if is_ok(retry_parsed):
                        cmd_outcome = await caller_app.command_result_async(retry_parsed.ok_value)
                        match cmd_outcome:
                            case Ok(CommandApplied(TaskEnqueued(handle=handle))):
                                if handle.task_id == retry_parsed.ok_value.value:
                                    retry_command_enqueued = True
                                    enqueued_handle = handle
                            case _:
                                pass

                if enqueued_handle is not None:
                    tracked_task_ids.append(str(enqueued_handle.task_id))
                    read, detail = await wait_task_handle_detail(
                        instance.app,
                        enqueued_handle,
                        timeout_s=TASK_TERMINAL_TIMEOUT_S,
                    )
                    retry_task_completed = detail.task_row.status == 'COMPLETED'
                    retry_task_result_exact = (
                        is_ok(read)
                        and isinstance(read.ok_value, Succeeded)
                        and read.ok_value.value == expected_value
                    )
                    retry_task_attempts = len(detail.attempts)

                    replay_cmd_text = ''
                    replay_app_name = f'fault_l47_replay_{driver}_{run_id[-8:]}'

                    async def _replay_body(conn: psycopg.AsyncConnection[Any] | AsyncConnection) -> None:
                        nonlocal replay_cmd_text
                        replay_q = await l47_task.with_options(
                            idempotency_key=idem_key,
                        ).send_in_async(
                            AppTransaction(conn, database=APP_DB_NAME),
                            label=label,
                        )
                        if is_ok(replay_q) and isinstance(replay_q.ok_value, Queued):
                            replay_cmd_text = str(replay_q.ok_value.command_id)

                    replay_tx = await _run_caller_tx_with_isolated_commit(
                        driver,
                        proxy_db_url=fault_env.producer_proxy_db_url,
                        application_name=replay_app_name,
                        opened_app_names=opened_app_names,
                        body=_replay_body,
                    )
                    if replay_tx.committed and replay_cmd_text:
                        replay_parsed = l47_task.parse_command_id(replay_cmd_text)
                        if is_ok(replay_parsed):
                            replay_outcome = await caller_app.command_result_async(
                                replay_parsed.ok_value,
                            )
                            match replay_outcome:
                                case Ok(CommandApplied(TaskKeyReplayed(handle=rep_handle))):
                                    replay_returned_same_id = (
                                        rep_handle.task_id == enqueued_handle.task_id
                                    )
                                case _:
                                    pass

                    async def _make_replay_probe(
                        _key: str = idem_key,
                        _label: str = label,
                    ) -> str:
                        replayed = await instance.fault_l47_send_in_echo.with_options(
                            idempotency_key=_key,
                        ).send_async(label=_label)
                        if not is_ok(replayed):
                            raise RuntimeError(f'INV-6 replay probe failed for {_key}: {replayed!r}')
                        return str(replayed.ok_value.task_id)

                    fault_env.register_keyed_send(
                        idem_key,
                        [str(enqueued_handle.task_id)],
                        replay_probe=_make_replay_probe,
                    )

                after_retry_ids = set(
                    await list_task_ids_by_name(instance.app, task_name='fault_l47_send_in_echo'),
                )
                retry_task_count = len(after_retry_ids - before_ids)
                tracked_task_ids.extend(sorted(after_retry_ids - before_ids))
            except _OPERATIONAL_ERRORS as exc:
                post_fault_error = f'{type(exc).__name__}: {exc}'
    finally:
        await asyncio.to_thread(
            _restore_producer_proxy_checked,
            fault_env,
            cleanup_errors,
            label=f'{row_id} finally',
        )
        await _verify_all_opened_backends_gone(
            fault_env,
            opened_app_names,
            cleanup_errors,
            label=row_id,
        )
        if caller_app is not None:
            try:
                await caller_app.get_broker().close_async()
            except _OPERATIONAL_ERRORS as exc:
                cleanup_errors.append(f'{row_id} close caller_app: {type(exc).__name__}: {exc}')

    obs = L47Observation(
        driver=driver,
        send_in_queued=send_in_queued,
        open_tx_command_not_recorded=open_tx_command_not_recorded,
        open_tx_order_count=open_tx_order_count,
        upstream_reset_toxic_active=upstream_reset_toxic_active,
        commit_connection_error=commit_connection_error,
        backend_gone_after_drop=backend_gone_after_drop,
        command_id_parsed=command_id_parsed,
        post_drop_order_count=post_drop_order_count,
        post_drop_command_not_recorded=post_drop_command_not_recorded,
        post_drop_task_count=post_drop_task_count,
        retry_send_in_queued=retry_send_in_queued,
        retry_committed=retry_committed,
        retry_operational_error=retry_operational_error,
        retry_order_count=retry_order_count,
        retry_command_enqueued=retry_command_enqueued,
        retry_task_count=retry_task_count,
        retry_task_completed=retry_task_completed,
        retry_task_result_exact=retry_task_result_exact,
        retry_task_attempts=retry_task_attempts,
        replay_returned_same_id=replay_returned_same_id,
        setup_failed=setup_error is not None,
        post_fault_error=post_fault_error,
    )
    decision = decide_l47_verdict(obs)

    reason_suffix = f' [reason={decision.reason}]' if decision.reason else ''
    if setup_error is not None:
        summary = f'SETUP_FAILED: {setup_error}{reason_suffix}'
    elif post_fault_error is not None:
        summary = f'INCONCLUSIVE (post-fault harness error): {post_fault_error}{reason_suffix}'
    elif retry_operational_error is not None:
        summary = f'INCONCLUSIVE (retry connection error): {retry_operational_error}{reason_suffix}'
    else:
        summary = (
            f'{driver}: upstream_rst={upstream_reset_toxic_active} commit_err={commit_error_class} '
            f'drop(orders={post_drop_order_count},not_rec={post_drop_command_not_recorded},'
            f'tasks={post_drop_task_count}) -> '
            f'retry(orders={retry_order_count},enq={retry_command_enqueued},'
            f'tasks={retry_task_count},done={retry_task_completed},'
            f'att={retry_task_attempts},replay={replay_returned_same_id}){reason_suffix}'
        )
    if cleanup_errors:
        summary = f'{summary}; cleanup_errors={cleanup_errors}'

    record = RowRecord(
        row=row_id,
        fault=f'Upstream reset_peer on COMMIT after send_in_async ({driver}) before server receives COMMIT',
        invariant='Neither app row nor task survives uncommitted reset; CommandNotRecorded returned; retry commits both atomically and runs once',
        clients=f'Python ({driver})',
        precondition=f'Caller writes app row + send_in_async in one {driver} transaction over producer-pg',
        verdict=decision.verdict,
        calibrated=False,
        summary=summary,
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        doc_limit_ref=decision.doc_limit_ref,
        metrics={
            'driver': driver,
            'verdict_reason': decision.reason,
            'setup_error': setup_error,
            'post_fault_error': post_fault_error,
            'retry_operational_error': retry_operational_error,
            'send_in_queued': send_in_queued,
            'open_tx_command_not_recorded': open_tx_command_not_recorded,
            'open_tx_order_count': open_tx_order_count,
            'upstream_reset_toxic_active': upstream_reset_toxic_active,
            'commit_connection_error': commit_connection_error,
            'commit_error_class': commit_error_class,
            'backend_gone_after_drop': backend_gone_after_drop,
            'command_id_parsed': command_id_parsed,
            'post_drop_order_count': post_drop_order_count,
            'post_drop_command_not_recorded': post_drop_command_not_recorded,
            'post_drop_task_count': post_drop_task_count,
            'retry_order_count': retry_order_count,
            'retry_command_enqueued': retry_command_enqueued,
            'retry_task_count': retry_task_count,
            'retry_task_completed': retry_task_completed,
            'retry_task_result_exact': retry_task_result_exact,
            'retry_task_attempts': retry_task_attempts,
            'replay_returned_same_id': replay_returned_same_id,
            'cleanup_errors': cleanup_errors,
        },
    )
    await fault_env.verify_and_record(
        record,
        expected_task_ids=sorted(set(tracked_task_ids)),
        final_exit_expectation=ExitExpectation.CLEAN_STOP,
    )
    if cleanup_errors:
        pytest.fail(f'{row_id} cleanup errors beside verdict {record.verdict.value}: {cleanup_errors}')


@pytest.mark.fault_row('L47-python-psycopg')
@pytest.mark.asyncio(loop_scope='session')
async def test_l47_python_psycopg(fault_env: FaultEnv) -> None:
    """Fault Row L47-python-psycopg (``send-in/conn-lost-before-commit``)."""
    await _run_l47_driver_row(fault_env, row_id='L47-python-psycopg', driver='psycopg')


@pytest.mark.fault_row('L47-python-sqlalchemy')
@pytest.mark.asyncio(loop_scope='session')
async def test_l47_python_sqlalchemy(fault_env: FaultEnv) -> None:
    """Fault Row L47-python-sqlalchemy (``send-in/conn-lost-before-commit``)."""
    await _run_l47_driver_row(fault_env, row_id='L47-python-sqlalchemy', driver='sqlalchemy')


# ---------------------------------------------------------------------------
# L48-send-in: send-in/lost-commit-reply (per driver + per-driver control)
# ---------------------------------------------------------------------------


async def _run_l48_send_in_driver_row(
    fault_env: FaultEnv,
    *,
    row_id: str,
    driver: DriverName,
) -> None:
    started = time.monotonic()
    run_id = fault_env.new_run_id(f'l48s_{driver[:3]}')
    tracked_task_ids: list[str] = []
    opened_app_names: list[str] = []
    cleanup_errors: list[str] = []
    setup_error: str | None = None
    post_fault_error: str | None = None
    caller_app: Horsies | None = None

    send_in_queued = False
    downstream_reset_toxic_active = False
    commit_connection_error = False
    commit_error_class: str | None = None
    backend_gone_after_rst = False
    command_id_parsed = False
    pre_retry_order_count: int | None = None
    post_rst_command_enqueued = False
    retry_send_in_queued = False
    retry_committed = False
    retry_operational_error: str | None = None
    retry_command_replayed_same_id = False
    final_task_count: int | None = None
    task_completed = False
    task_result_exact = False
    task_attempts = 0

    control_send_in_queued = False
    control_upstream_reset_toxic_active = False
    control_commit_connection_error = False
    control_backend_gone = False
    control_command_id_parsed = False
    control_order_count: int | None = None
    control_command_not_recorded = False
    control_task_count: int | None = None

    try:
        try:
            await fault_env.start_worker_ready()
            caller_app = await _build_send_in_app(fault_env, retain_rerun_input_default=False)

            @caller_app.task(name='fault_l48_send_in_echo')
            def l48_send_task(*, label: str) -> Result[str, TaskError]:
                return Ok(f'l48_send_in_ok:{label}')
        except _OPERATIONAL_ERRORS as exc:
            setup_error = f'{type(exc).__name__}: {exc}'

        if setup_error is None:
            assert caller_app is not None
            try:
                order_key = f'l48s_{driver}_{run_id}'
                idem_key = f'l48s_key_{driver}_{run_id}'
                label = f'l48s_{driver}_{run_id}'
                expected_value = f'l48_send_in_ok:{label}'
                app_name = f'fault_l48s_{driver}_{run_id[-8:]}'
                toxic_name = f'l48s_dn_rst_{driver}'
                before_ids = set(
                    await list_task_ids_by_name(instance.app, task_name='fault_l48_send_in_echo'),
                )
                cmd_text = ''

                async def _attempt1_body(conn: psycopg.AsyncConnection[Any] | AsyncConnection) -> None:
                    nonlocal send_in_queued, downstream_reset_toxic_active, cmd_text
                    await _insert_order_row(conn, order_key=order_key)
                    queued_res = await l48_send_task.with_options(
                        idempotency_key=idem_key,
                    ).send_in_async(
                        AppTransaction(conn, database=APP_DB_NAME),
                        label=label,
                    )
                    if is_ok(queued_res) and isinstance(queued_res.ok_value, Queued):
                        send_in_queued = True
                        cmd_text = str(queued_res.ok_value.command_id)
                    fault_env.mark_fault_injected(
                        f'{row_id} downstream reset_peer on COMMIT',
                    )
                    downstream_reset_toxic_active = await asyncio.to_thread(
                        _install_reset_peer_proven,
                        fault_env,
                        toxic_name=toxic_name,
                        stream='downstream',
                    )

                try:
                    outcome1 = await _run_caller_tx_with_isolated_commit(
                        driver,
                        proxy_db_url=fault_env.producer_proxy_db_url,
                        application_name=app_name,
                        opened_app_names=opened_app_names,
                        body=_attempt1_body,
                    )
                    commit_connection_error = outcome1.commit_connection_error
                    commit_error_class = outcome1.commit_error_class
                finally:
                    await asyncio.to_thread(
                        _restore_producer_proxy_checked,
                        fault_env,
                        cleanup_errors,
                        label=f'{row_id} after downstream RST',
                    )

                backend_gone_after_rst = await asyncio.to_thread(
                    wait_app_backends_gone,
                    fault_env.direct_db_url,
                    application_name=app_name,
                    timeout_s=BACKEND_GONE_TIMEOUT_S,
                )

                parsed_res = l48_send_task.parse_command_id(cmd_text) if cmd_text else None
                command_id_parsed = parsed_res is not None and is_ok(parsed_res)
                pre_retry_order_count = await asyncio.to_thread(
                    count_send_in_orders,
                    fault_env.direct_db_url,
                    order_key=order_key,
                )

                first_handle = None
                if parsed_res is not None and is_ok(parsed_res):
                    outcome = await caller_app.command_result_async(parsed_res.ok_value)
                    match outcome:
                        case Ok(CommandApplied(TaskEnqueued(handle=handle))):
                            if handle.task_id == parsed_res.ok_value.value:
                                post_rst_command_enqueued = True
                                first_handle = handle
                        case _:
                            pass

                # Retry the caller transaction with the same idempotency_key.
                retry_cmd_text = ''
                retry_app_name = f'fault_l48s_retry_{driver}_{run_id[-8:]}'

                async def _retry_body(conn: psycopg.AsyncConnection[Any] | AsyncConnection) -> None:
                    nonlocal retry_send_in_queued, retry_cmd_text
                    await _insert_order_row(
                        conn,
                        order_key=order_key,
                        on_conflict_do_nothing=True,
                    )
                    retry_q = await l48_send_task.with_options(
                        idempotency_key=idem_key,
                    ).send_in_async(
                        AppTransaction(conn, database=APP_DB_NAME),
                        label=label,
                    )
                    if is_ok(retry_q) and isinstance(retry_q.ok_value, Queued):
                        retry_send_in_queued = True
                        retry_cmd_text = str(retry_q.ok_value.command_id)

                try:
                    retry_tx = await _run_caller_tx_with_isolated_commit(
                        driver,
                        proxy_db_url=fault_env.producer_proxy_db_url,
                        application_name=retry_app_name,
                        opened_app_names=opened_app_names,
                        body=_retry_body,
                    )
                    retry_committed = retry_tx.committed
                    if not retry_tx.committed and retry_tx.commit_connection_error:
                        retry_operational_error = retry_tx.commit_error_detail
                except CALLER_TX_ERRORS as exc:
                    if is_pg_connection_commit_error(exc):
                        retry_operational_error = f'{type(exc).__name__}: {exc}'
                    else:
                        retry_committed = False

                if retry_cmd_text and first_handle is not None and retry_operational_error is None:
                    retry_parsed = l48_send_task.parse_command_id(retry_cmd_text)
                    if is_ok(retry_parsed):
                        retry_outcome = await caller_app.command_result_async(
                            retry_parsed.ok_value,
                        )
                        match retry_outcome:
                            case Ok(CommandApplied(TaskKeyReplayed(handle=rep_handle))):
                                retry_command_replayed_same_id = (
                                    rep_handle.task_id == first_handle.task_id
                                )
                            case _:
                                pass

                if first_handle is not None:
                    tracked_task_ids.append(str(first_handle.task_id))
                    read, detail = await wait_task_handle_detail(
                        instance.app,
                        first_handle,
                        timeout_s=TASK_TERMINAL_TIMEOUT_S,
                    )
                    task_completed = detail.task_row.status == 'COMPLETED'
                    task_result_exact = (
                        is_ok(read)
                        and isinstance(read.ok_value, Succeeded)
                        and read.ok_value.value == expected_value
                    )
                    task_attempts = len(detail.attempts)

                    async def _make_replay_probe(
                        _key: str = idem_key,
                        _label: str = label,
                    ) -> str:
                        replayed = await instance.fault_l48_send_in_echo.with_options(
                            idempotency_key=_key,
                        ).send_async(label=_label)
                        if not is_ok(replayed):
                            raise RuntimeError(f'INV-6 replay probe failed for {_key}: {replayed!r}')
                        return str(replayed.ok_value.task_id)

                    fault_env.register_keyed_send(
                        idem_key,
                        [str(first_handle.task_id)],
                        replay_probe=_make_replay_probe,
                    )

                after_ids = set(
                    await list_task_ids_by_name(instance.app, task_name='fault_l48_send_in_echo'),
                )
                final_task_count = len(after_ids - before_ids)
                tracked_task_ids.extend(sorted(after_ids - before_ids))

                # Paired per-driver uncommitted control: upstream reset_peer -> CommandNotRecorded + 0 tasks.
                ctrl_order_key = f'l48s_ctrl_{driver}_{run_id}'
                ctrl_idem_key = f'l48s_ctrl_key_{driver}_{run_id}'
                ctrl_app_name = f'fault_l48s_ctrl_{driver}_{run_id[-8:]}'
                ctrl_toxic_name = f'l48s_ctrl_up_rst_{driver}'
                ctrl_before_ids = set(
                    await list_task_ids_by_name(instance.app, task_name='fault_l48_send_in_echo'),
                )
                ctrl_cmd_text = ''

                async def _ctrl_body(conn: psycopg.AsyncConnection[Any] | AsyncConnection) -> None:
                    nonlocal control_send_in_queued, control_upstream_reset_toxic_active, ctrl_cmd_text
                    await _insert_order_row(conn, order_key=ctrl_order_key)
                    ctrl_q = await l48_send_task.with_options(
                        idempotency_key=ctrl_idem_key,
                    ).send_in_async(
                        AppTransaction(conn, database=APP_DB_NAME),
                        label=f'ctrl_{driver}_{run_id}',
                    )
                    if is_ok(ctrl_q) and isinstance(ctrl_q.ok_value, Queued):
                        control_send_in_queued = True
                        ctrl_cmd_text = str(ctrl_q.ok_value.command_id)
                    control_upstream_reset_toxic_active = await asyncio.to_thread(
                        _install_reset_peer_proven,
                        fault_env,
                        toxic_name=ctrl_toxic_name,
                        stream='upstream',
                    )

                try:
                    ctrl_outcome = await _run_caller_tx_with_isolated_commit(
                        driver,
                        proxy_db_url=fault_env.producer_proxy_db_url,
                        application_name=ctrl_app_name,
                        opened_app_names=opened_app_names,
                        body=_ctrl_body,
                    )
                    control_commit_connection_error = ctrl_outcome.commit_connection_error
                finally:
                    await asyncio.to_thread(
                        _restore_producer_proxy_checked,
                        fault_env,
                        cleanup_errors,
                        label=f'{row_id} control',
                    )

                control_backend_gone = await asyncio.to_thread(
                    wait_app_backends_gone,
                    fault_env.direct_db_url,
                    application_name=ctrl_app_name,
                    timeout_s=BACKEND_GONE_TIMEOUT_S,
                )
                ctrl_parsed = l48_send_task.parse_command_id(ctrl_cmd_text) if ctrl_cmd_text else None
                control_command_id_parsed = ctrl_parsed is not None and is_ok(ctrl_parsed)
                control_order_count = await asyncio.to_thread(
                    count_send_in_orders,
                    fault_env.direct_db_url,
                    order_key=ctrl_order_key,
                )
                if ctrl_parsed is not None and is_ok(ctrl_parsed):
                    ctrl_res = await caller_app.command_result_async(ctrl_parsed.ok_value)
                    control_command_not_recorded = ctrl_res == Ok(CommandNotRecorded())
                ctrl_after_ids = set(
                    await list_task_ids_by_name(instance.app, task_name='fault_l48_send_in_echo'),
                )
                control_task_count = len(ctrl_after_ids - ctrl_before_ids)
            except _OPERATIONAL_ERRORS as exc:
                post_fault_error = f'{type(exc).__name__}: {exc}'
    finally:
        await asyncio.to_thread(
            _restore_producer_proxy_checked,
            fault_env,
            cleanup_errors,
            label=f'{row_id} finally',
        )
        await _verify_all_opened_backends_gone(
            fault_env,
            opened_app_names,
            cleanup_errors,
            label=row_id,
        )
        if caller_app is not None:
            try:
                await caller_app.get_broker().close_async()
            except _OPERATIONAL_ERRORS as exc:
                cleanup_errors.append(f'{row_id} close caller_app: {type(exc).__name__}: {exc}')

    obs = L48SendInObservation(
        driver=driver,
        send_in_queued=send_in_queued,
        downstream_reset_toxic_active=downstream_reset_toxic_active,
        commit_connection_error=commit_connection_error,
        backend_gone_after_rst=backend_gone_after_rst,
        command_id_parsed=command_id_parsed,
        pre_retry_order_count=pre_retry_order_count,
        post_rst_command_enqueued=post_rst_command_enqueued,
        retry_send_in_queued=retry_send_in_queued,
        retry_committed=retry_committed,
        retry_operational_error=retry_operational_error,
        retry_command_replayed_same_id=retry_command_replayed_same_id,
        final_task_count=final_task_count,
        task_completed=task_completed,
        task_result_exact=task_result_exact,
        task_attempts=task_attempts,
        control_send_in_queued=control_send_in_queued,
        control_upstream_reset_toxic_active=control_upstream_reset_toxic_active,
        control_commit_connection_error=control_commit_connection_error,
        control_backend_gone=control_backend_gone,
        control_command_id_parsed=control_command_id_parsed,
        control_order_count=control_order_count,
        control_command_not_recorded=control_command_not_recorded,
        control_task_count=control_task_count,
        setup_failed=setup_error is not None,
        post_fault_error=post_fault_error,
    )
    decision = decide_l48_send_in_verdict(obs)

    reason_suffix = f' [reason={decision.reason}]' if decision.reason else ''
    if setup_error is not None:
        summary = f'SETUP_FAILED: {setup_error}{reason_suffix}'
    elif post_fault_error is not None:
        summary = f'INCONCLUSIVE (post-fault harness error): {post_fault_error}{reason_suffix}'
    elif retry_operational_error is not None:
        summary = f'INCONCLUSIVE (retry connection error): {retry_operational_error}{reason_suffix}'
    else:
        summary = (
            f'{driver}: downstream_rst={downstream_reset_toxic_active} commit_err={commit_error_class} '
            f'pre_orders={pre_retry_order_count} post_rst_enq={post_rst_command_enqueued} '
            f'retry_replay={retry_command_replayed_same_id} tasks={final_task_count} '
            f'done={task_completed} att={task_attempts}; '
            f'ctrl(orders={control_order_count},not_rec={control_command_not_recorded},'
            f'tasks={control_task_count}){reason_suffix}'
        )
    if cleanup_errors:
        summary = f'{summary}; cleanup_errors={cleanup_errors}'

    record = RowRecord(
        row=row_id,
        fault=(
            f'Downstream reset_peer on COMMIT after send_in_async ({driver}) + paired upstream '
            f'reset_peer uncommitted control (toxic firing inferred from active toxic + COMMIT '
            f'connection error + committed pre-retry order row)'
        ),
        invariant=(
            'command_result_async(parse_command_id) recovers TaskEnqueued after lost COMMIT reply; '
            'keyed retry replays TaskKeyReplayed producing one task per key; uncommitted control '
            'returns CommandNotRecorded'
        ),
        clients=f'Python ({driver})',
        precondition=f'Caller persists str(command_id) and uses idempotency_key in {driver} transaction',
        verdict=decision.verdict,
        calibrated=False,
        summary=summary,
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        doc_limit_ref=decision.doc_limit_ref,
        metrics={
            'driver': driver,
            'verdict_reason': decision.reason,
            'setup_error': setup_error,
            'post_fault_error': post_fault_error,
            'retry_operational_error': retry_operational_error,
            'downstream_reset_toxic_active': downstream_reset_toxic_active,
            'commit_connection_error': commit_connection_error,
            'commit_error_class': commit_error_class,
            'backend_gone_after_rst': backend_gone_after_rst,
            'pre_retry_order_count': pre_retry_order_count,
            'post_rst_command_enqueued': post_rst_command_enqueued,
            'retry_command_replayed_same_id': retry_command_replayed_same_id,
            'final_task_count': final_task_count,
            'task_completed': task_completed,
            'task_result_exact': task_result_exact,
            'task_attempts': task_attempts,
            'control': {
                'upstream_reset_toxic_active': control_upstream_reset_toxic_active,
                'commit_connection_error': control_commit_connection_error,
                'backend_gone': control_backend_gone,
                'order_count': control_order_count,
                'command_not_recorded': control_command_not_recorded,
                'task_count': control_task_count,
            },
            'cleanup_errors': cleanup_errors,
        },
    )
    await fault_env.verify_and_record(
        record,
        expected_task_ids=sorted(set(tracked_task_ids)),
        final_exit_expectation=ExitExpectation.CLEAN_STOP,
    )
    if cleanup_errors:
        pytest.fail(f'{row_id} cleanup errors beside verdict {record.verdict.value}: {cleanup_errors}')


@pytest.mark.fault_row('L48-send-in-python-psycopg')
@pytest.mark.asyncio(loop_scope='session')
async def test_l48_send_in_python_psycopg(fault_env: FaultEnv) -> None:
    """Fault Row L48-send-in-python-psycopg (``send-in/lost-commit-reply``)."""
    await _run_l48_send_in_driver_row(
        fault_env,
        row_id='L48-send-in-python-psycopg',
        driver='psycopg',
    )


@pytest.mark.fault_row('L48-send-in-python-sqlalchemy')
@pytest.mark.asyncio(loop_scope='session')
async def test_l48_send_in_python_sqlalchemy(fault_env: FaultEnv) -> None:
    """Fault Row L48-send-in-python-sqlalchemy (``send-in/lost-commit-reply``)."""
    await _run_l48_send_in_driver_row(
        fault_env,
        row_id='L48-send-in-python-sqlalchemy',
        driver='sqlalchemy',
    )


# ---------------------------------------------------------------------------
# L48-rerun-in: rerun-in-caller-tx/lost-commit-reply (per driver + control)
# ---------------------------------------------------------------------------


async def _run_l48_rerun_in_driver_row(
    fault_env: FaultEnv,
    *,
    row_id: str,
    driver: DriverName,
) -> None:
    started = time.monotonic()
    run_id = fault_env.new_run_id(f'l48r_{driver[:3]}')
    tracked_task_ids: list[str] = []
    opened_app_names: list[str] = []
    cleanup_errors: list[str] = []
    setup_error: str | None = None
    post_fault_error: str | None = None
    caller_app: Horsies | None = None

    source_failed_with_seed_error = False
    rerun_in_queued = False
    downstream_reset_toxic_active = False
    commit_connection_error = False
    commit_error_class: str | None = None
    backend_gone_after_rst = False
    command_id_parsed = False
    pre_retry_order_count: int | None = None
    post_rst_rerun_enqueued = False
    retry_rerun_in_queued = False
    retry_committed = False
    retry_operational_error: str | None = None
    retry_command_replayed_same_id = False
    final_task_count_delta: int | None = None
    rerun_task_completed = False
    rerun_task_result_exact = False
    rerun_task_attempts = 0

    control_source_failed_with_seed_error = False
    control_rerun_in_queued = False
    control_upstream_reset_toxic_active = False
    control_commit_connection_error = False
    control_backend_gone = False
    control_command_id_parsed = False
    control_order_count: int | None = None
    control_command_not_recorded = False
    control_unexpected_task_count: int | None = None

    rerun_policy = RerunEnqueuePolicy(
        retention=timedelta(days=RERUN_RETENTION_DAYS),
        retain_rerun_input=True,
        reservation_window=timedelta(hours=RERUN_RESERVATION_HOURS),
    )

    try:
        try:
            await fault_env.start_worker_ready()
            caller_app = await _build_send_in_app(fault_env, retain_rerun_input_default=True)

            @caller_app.task(name='fault_l48_rerun_source')
            def l48_source_task(
                *,
                run_id: str,
                case_id: str,
                label: str,
            ) -> Result[str, TaskError]:
                return Err(TaskError(code=RERUN_SEED_ERROR_CODE, message=f'stub:{run_id}:{case_id}:{label}'))
        except _OPERATIONAL_ERRORS as exc:
            setup_error = f'{type(exc).__name__}: {exc}'

        if setup_error is None:
            assert caller_app is not None

            async def _seed_failed_source(*, case_id: str, label: str) -> tuple[UUID, bool]:
                sent = await l48_source_task.send_async(
                    run_id=run_id,
                    case_id=case_id,
                    label=label,
                )
                if not is_ok(sent):
                    raise RuntimeError(f'Failed to enqueue L48 rerun source {case_id}: {sent!r}')
                src_handle = sent.ok_value
                tracked_task_ids.append(str(src_handle.task_id))
                _, src_detail = await wait_task_handle_detail(
                    instance.app,
                    src_handle,
                    timeout_s=TASK_TERMINAL_TIMEOUT_S,
                )
                failed_ok = (
                    src_detail.task_row.status == 'FAILED'
                    and src_detail.task_row.error_code == RERUN_SEED_ERROR_CODE
                )
                return src_handle.task_id, failed_ok

            try:
                case_id = f'l48r_{driver}'
                label = f'l48r_{driver}_{run_id}'
                order_key = f'l48r_ord_{driver}_{run_id}'
                idem_key = f'l48r_key_{driver}_{run_id}'
                app_name = f'fault_l48r_{driver}_{run_id[-8:]}'
                toxic_name = f'l48r_dn_rst_{driver}'
                expected_rerun_value = f'l48_rerun_ok:{label}'

                before_ids = set(
                    await list_task_ids_by_name(instance.app, task_name='fault_l48_rerun_source'),
                )
                source_task_id, source_failed_with_seed_error = await _seed_failed_source(
                    case_id=case_id,
                    label=label,
                )
                rerun_cmd = RerunCommand(
                    source_task_id=source_task_id,
                    good_until=None,
                    idempotency_key=idem_key,
                )
                cmd_text = ''

                async def _attempt1_body(conn: psycopg.AsyncConnection[Any] | AsyncConnection) -> None:
                    nonlocal rerun_in_queued, downstream_reset_toxic_active, cmd_text
                    await _insert_order_row(conn, order_key=order_key)
                    queued_res = await caller_app.rerun_task_in_async(
                        AppTransaction(conn, database=APP_DB_NAME),
                        rerun_cmd,
                        rerun_policy,
                    )
                    if is_ok(queued_res) and isinstance(queued_res.ok_value, Queued):
                        rerun_in_queued = True
                        cmd_text = str(queued_res.ok_value.command_id)
                    fault_env.mark_fault_injected(
                        f'{row_id} downstream reset_peer on COMMIT',
                    )
                    downstream_reset_toxic_active = await asyncio.to_thread(
                        _install_reset_peer_proven,
                        fault_env,
                        toxic_name=toxic_name,
                        stream='downstream',
                    )

                try:
                    outcome1 = await _run_caller_tx_with_isolated_commit(
                        driver,
                        proxy_db_url=fault_env.producer_proxy_db_url,
                        application_name=app_name,
                        opened_app_names=opened_app_names,
                        body=_attempt1_body,
                    )
                    commit_connection_error = outcome1.commit_connection_error
                    commit_error_class = outcome1.commit_error_class
                finally:
                    await asyncio.to_thread(
                        _restore_producer_proxy_checked,
                        fault_env,
                        cleanup_errors,
                        label=f'{row_id} after downstream RST',
                    )

                backend_gone_after_rst = await asyncio.to_thread(
                    wait_app_backends_gone,
                    fault_env.direct_db_url,
                    application_name=app_name,
                    timeout_s=BACKEND_GONE_TIMEOUT_S,
                )

                parsed_res = caller_app.parse_rerun_command_id(cmd_text) if cmd_text else None
                command_id_parsed = parsed_res is not None and is_ok(parsed_res)
                pre_retry_order_count = await asyncio.to_thread(
                    count_send_in_orders,
                    fault_env.direct_db_url,
                    order_key=order_key,
                )

                first_rerun_task_id: UUID | None = None
                if parsed_res is not None and is_ok(parsed_res):
                    outcome = await caller_app.command_result_async(parsed_res.ok_value)
                    match outcome:
                        case Ok(
                            CommandApplied(
                                RerunEnqueued(
                                    new_task_id=new_tid,
                                    source_task_id=src_tid,
                                    rerun_root_task_id=root_tid,
                                ),
                            ),
                        ):
                            if (
                                new_tid == parsed_res.ok_value.value
                                and src_tid == source_task_id
                                and root_tid == source_task_id
                            ):
                                post_rst_rerun_enqueued = True
                                first_rerun_task_id = new_tid
                        case _:
                            pass

                # Retry the caller transaction with the same idempotency_key.
                retry_cmd_text = ''
                retry_app_name = f'fault_l48r_retry_{driver}_{run_id[-8:]}'

                async def _retry_body(conn: psycopg.AsyncConnection[Any] | AsyncConnection) -> None:
                    nonlocal retry_rerun_in_queued, retry_cmd_text
                    await _insert_order_row(
                        conn,
                        order_key=order_key,
                        on_conflict_do_nothing=True,
                    )
                    retry_q = await caller_app.rerun_task_in_async(
                        AppTransaction(conn, database=APP_DB_NAME),
                        rerun_cmd,
                        rerun_policy,
                    )
                    if is_ok(retry_q) and isinstance(retry_q.ok_value, Queued):
                        retry_rerun_in_queued = True
                        retry_cmd_text = str(retry_q.ok_value.command_id)

                try:
                    retry_tx = await _run_caller_tx_with_isolated_commit(
                        driver,
                        proxy_db_url=fault_env.producer_proxy_db_url,
                        application_name=retry_app_name,
                        opened_app_names=opened_app_names,
                        body=_retry_body,
                    )
                    retry_committed = retry_tx.committed
                    if not retry_tx.committed and retry_tx.commit_connection_error:
                        retry_operational_error = retry_tx.commit_error_detail
                except CALLER_TX_ERRORS as exc:
                    if is_pg_connection_commit_error(exc):
                        retry_operational_error = f'{type(exc).__name__}: {exc}'
                    else:
                        retry_committed = False

                if retry_cmd_text and first_rerun_task_id is not None and retry_operational_error is None:
                    retry_parsed = caller_app.parse_rerun_command_id(retry_cmd_text)
                    if is_ok(retry_parsed):
                        retry_outcome = await caller_app.command_result_async(
                            retry_parsed.ok_value,
                        )
                        match retry_outcome:
                            case Ok(
                                CommandApplied(
                                    RerunKeyReplayed(existing_task_id=existing_tid),
                                ),
                            ):
                                retry_command_replayed_same_id = (
                                    existing_tid == first_rerun_task_id
                                )
                            case _:
                                pass

                if first_rerun_task_id is not None:
                    tracked_task_ids.append(str(first_rerun_task_id))
                    rerun_detail = await wait_task_detail(
                        instance.app,
                        first_rerun_task_id,
                        timeout_s=TASK_TERMINAL_TIMEOUT_S,
                    )
                    rerun_read = await instance.app.get_result_async(
                        first_rerun_task_id,
                        wait_ms=RERUN_RESULT_WAIT_MS,
                    )
                    rerun_task_completed = rerun_detail.task_row.status == 'COMPLETED'
                    rerun_task_result_exact = (
                        is_ok(rerun_read)
                        and isinstance(rerun_read.ok_value, Succeeded)
                        and rerun_read.ok_value.value == expected_rerun_value
                    )
                    rerun_task_attempts = len(rerun_detail.attempts)

                after_ids = set(
                    await list_task_ids_by_name(instance.app, task_name='fault_l48_rerun_source'),
                )
                final_task_count_delta = len(after_ids - before_ids)
                tracked_task_ids.extend(sorted(after_ids - before_ids))

                # Paired per-driver uncommitted control: upstream reset_peer -> CommandNotRecorded.
                ctrl_before_ids = set(
                    await list_task_ids_by_name(instance.app, task_name='fault_l48_rerun_source'),
                )
                ctrl_source_id, control_source_failed_with_seed_error = await _seed_failed_source(
                    case_id=f'l48r_ctrl_{driver}',
                    label=f'ctrl_{driver}_{run_id}',
                )
                ctrl_order_key = f'l48r_ctrl_ord_{driver}_{run_id}'
                ctrl_app_name = f'fault_l48r_ctrl_{driver}_{run_id[-8:]}'
                ctrl_toxic_name = f'l48r_ctrl_up_rst_{driver}'
                ctrl_cmd_text = ''

                async def _ctrl_body(conn: psycopg.AsyncConnection[Any] | AsyncConnection) -> None:
                    nonlocal control_rerun_in_queued, control_upstream_reset_toxic_active, ctrl_cmd_text
                    await _insert_order_row(conn, order_key=ctrl_order_key)
                    ctrl_q = await caller_app.rerun_task_in_async(
                        AppTransaction(conn, database=APP_DB_NAME),
                        RerunCommand(
                            source_task_id=ctrl_source_id,
                            good_until=None,
                            idempotency_key=f'l48r_ctrl_key_{driver}_{run_id}',
                        ),
                        rerun_policy,
                    )
                    if is_ok(ctrl_q) and isinstance(ctrl_q.ok_value, Queued):
                        control_rerun_in_queued = True
                        ctrl_cmd_text = str(ctrl_q.ok_value.command_id)
                    control_upstream_reset_toxic_active = await asyncio.to_thread(
                        _install_reset_peer_proven,
                        fault_env,
                        toxic_name=ctrl_toxic_name,
                        stream='upstream',
                    )

                try:
                    ctrl_outcome = await _run_caller_tx_with_isolated_commit(
                        driver,
                        proxy_db_url=fault_env.producer_proxy_db_url,
                        application_name=ctrl_app_name,
                        opened_app_names=opened_app_names,
                        body=_ctrl_body,
                    )
                    control_commit_connection_error = ctrl_outcome.commit_connection_error
                finally:
                    await asyncio.to_thread(
                        _restore_producer_proxy_checked,
                        fault_env,
                        cleanup_errors,
                        label=f'{row_id} control',
                    )

                control_backend_gone = await asyncio.to_thread(
                    wait_app_backends_gone,
                    fault_env.direct_db_url,
                    application_name=ctrl_app_name,
                    timeout_s=BACKEND_GONE_TIMEOUT_S,
                )
                ctrl_parsed = (
                    caller_app.parse_rerun_command_id(ctrl_cmd_text) if ctrl_cmd_text else None
                )
                control_command_id_parsed = ctrl_parsed is not None and is_ok(ctrl_parsed)
                control_order_count = await asyncio.to_thread(
                    count_send_in_orders,
                    fault_env.direct_db_url,
                    order_key=ctrl_order_key,
                )
                if ctrl_parsed is not None and is_ok(ctrl_parsed):
                    ctrl_res = await caller_app.command_result_async(ctrl_parsed.ok_value)
                    control_command_not_recorded = ctrl_res == Ok(CommandNotRecorded())
                ctrl_after_ids = set(
                    await list_task_ids_by_name(instance.app, task_name='fault_l48_rerun_source'),
                )
                # Besides ctrl_source_id itself, zero new tasks may appear after the aborted rerun_task_in.
                unexpected_new_ids = ctrl_after_ids - ctrl_before_ids - {str(ctrl_source_id)}
                control_unexpected_task_count = len(unexpected_new_ids)
            except _OPERATIONAL_ERRORS as exc:
                post_fault_error = f'{type(exc).__name__}: {exc}'
    finally:
        await asyncio.to_thread(
            _restore_producer_proxy_checked,
            fault_env,
            cleanup_errors,
            label=f'{row_id} finally',
        )
        await _verify_all_opened_backends_gone(
            fault_env,
            opened_app_names,
            cleanup_errors,
            label=row_id,
        )
        if caller_app is not None:
            try:
                await caller_app.get_broker().close_async()
            except _OPERATIONAL_ERRORS as exc:
                cleanup_errors.append(f'{row_id} close caller_app: {type(exc).__name__}: {exc}')

    obs = L48RerunInObservation(
        driver=driver,
        source_failed_with_seed_error=source_failed_with_seed_error,
        rerun_in_queued=rerun_in_queued,
        downstream_reset_toxic_active=downstream_reset_toxic_active,
        commit_connection_error=commit_connection_error,
        backend_gone_after_rst=backend_gone_after_rst,
        command_id_parsed=command_id_parsed,
        pre_retry_order_count=pre_retry_order_count,
        post_rst_rerun_enqueued=post_rst_rerun_enqueued,
        retry_rerun_in_queued=retry_rerun_in_queued,
        retry_committed=retry_committed,
        retry_operational_error=retry_operational_error,
        retry_command_replayed_same_id=retry_command_replayed_same_id,
        final_task_count_delta=final_task_count_delta,
        rerun_task_completed=rerun_task_completed,
        rerun_task_result_exact=rerun_task_result_exact,
        rerun_task_attempts=rerun_task_attempts,
        control_source_failed_with_seed_error=control_source_failed_with_seed_error,
        control_rerun_in_queued=control_rerun_in_queued,
        control_upstream_reset_toxic_active=control_upstream_reset_toxic_active,
        control_commit_connection_error=control_commit_connection_error,
        control_backend_gone=control_backend_gone,
        control_command_id_parsed=control_command_id_parsed,
        control_order_count=control_order_count,
        control_command_not_recorded=control_command_not_recorded,
        control_unexpected_task_count=control_unexpected_task_count,
        setup_failed=setup_error is not None,
        post_fault_error=post_fault_error,
    )
    decision = decide_l48_rerun_in_verdict(obs)

    reason_suffix = f' [reason={decision.reason}]' if decision.reason else ''
    if setup_error is not None:
        summary = f'SETUP_FAILED: {setup_error}{reason_suffix}'
    elif post_fault_error is not None:
        summary = f'INCONCLUSIVE (post-fault harness error): {post_fault_error}{reason_suffix}'
    elif retry_operational_error is not None:
        summary = f'INCONCLUSIVE (retry connection error): {retry_operational_error}{reason_suffix}'
    else:
        summary = (
            f'{driver}: downstream_rst={downstream_reset_toxic_active} commit_err={commit_error_class} '
            f'pre_orders={pre_retry_order_count} post_rst_enq={post_rst_rerun_enqueued} '
            f'retry_replay={retry_command_replayed_same_id} task_delta={final_task_count_delta} '
            f'done={rerun_task_completed} att={rerun_task_attempts}; '
            f'ctrl(orders={control_order_count},not_rec={control_command_not_recorded},'
            f'unexpected_tasks={control_unexpected_task_count}){reason_suffix}'
        )
    if cleanup_errors:
        summary = f'{summary}; cleanup_errors={cleanup_errors}'

    record = RowRecord(
        row=row_id,
        fault=(
            f'Downstream reset_peer on COMMIT after rerun_task_in_async ({driver}) + paired '
            f'upstream reset_peer uncommitted control (toxic firing inferred from active toxic + '
            f'COMMIT connection error + committed pre-retry order row)'
        ),
        invariant=(
            'command_result_async(parse_rerun_command_id) recovers RerunEnqueued after lost COMMIT '
            'reply; keyed retry replays RerunKeyReplayed producing one rerun per key; rerun '
            'executes to COMPLETED; uncommitted control returns CommandNotRecorded'
        ),
        clients=f'Python ({driver})',
        precondition=(
            f'Source task failed with {RERUN_SEED_ERROR_CODE} under retain_rerun_input_default=True; '
            f'caller persists str(command_id) and uses idempotency_key in {driver} transaction'
        ),
        verdict=decision.verdict,
        calibrated=False,
        summary=summary,
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        doc_limit_ref=decision.doc_limit_ref,
        metrics={
            'driver': driver,
            'verdict_reason': decision.reason,
            'setup_error': setup_error,
            'post_fault_error': post_fault_error,
            'retry_operational_error': retry_operational_error,
            'source_failed_with_seed_error': source_failed_with_seed_error,
            'downstream_reset_toxic_active': downstream_reset_toxic_active,
            'commit_connection_error': commit_connection_error,
            'commit_error_class': commit_error_class,
            'backend_gone_after_rst': backend_gone_after_rst,
            'pre_retry_order_count': pre_retry_order_count,
            'post_rst_rerun_enqueued': post_rst_rerun_enqueued,
            'retry_command_replayed_same_id': retry_command_replayed_same_id,
            'final_task_count_delta': final_task_count_delta,
            'rerun_task_completed': rerun_task_completed,
            'rerun_task_result_exact': rerun_task_result_exact,
            'rerun_task_attempts': rerun_task_attempts,
            'control': {
                'upstream_reset_toxic_active': control_upstream_reset_toxic_active,
                'commit_connection_error': control_commit_connection_error,
                'backend_gone': control_backend_gone,
                'order_count': control_order_count,
                'command_not_recorded': control_command_not_recorded,
                'unexpected_task_count': control_unexpected_task_count,
            },
            'cleanup_errors': cleanup_errors,
        },
    )
    await fault_env.verify_and_record(
        record,
        expected_task_ids=sorted(set(tracked_task_ids)),
        final_exit_expectation=ExitExpectation.CLEAN_STOP,
    )
    if cleanup_errors:
        pytest.fail(f'{row_id} cleanup errors beside verdict {record.verdict.value}: {cleanup_errors}')


@pytest.mark.fault_row('L48-rerun-in-python-psycopg')
@pytest.mark.asyncio(loop_scope='session')
async def test_l48_rerun_in_python_psycopg(fault_env: FaultEnv) -> None:
    """Fault Row L48-rerun-in-python-psycopg (``rerun-in-caller-tx/lost-commit-reply``)."""
    await _run_l48_rerun_in_driver_row(
        fault_env,
        row_id='L48-rerun-in-python-psycopg',
        driver='psycopg',
    )


@pytest.mark.fault_row('L48-rerun-in-python-sqlalchemy')
@pytest.mark.asyncio(loop_scope='session')
async def test_l48_rerun_in_python_sqlalchemy(fault_env: FaultEnv) -> None:
    """Fault Row L48-rerun-in-python-sqlalchemy (``rerun-in-caller-tx/lost-commit-reply``)."""
    await _run_l48_rerun_in_driver_row(
        fault_env,
        row_id='L48-rerun-in-python-sqlalchemy',
        driver='sqlalchemy',
    )


# ---------------------------------------------------------------------------
# Rust (sqlx, tokio-postgres) and TypeScript (pg, postgres-js) helpers
# ---------------------------------------------------------------------------


async def _client_ctl_json(
    fault_env: FaultEnv,
    spec: ClientSpec,
    args: list[str],
    *,
    timeout_s: float = CTL_DEFAULT_TIMEOUT_S,
    env: Mapping[str, str] | None = None,
) -> Any:
    cmd = [*spec.ctl_prefix, *args]
    rc, stdout, stderr = await asyncio.to_thread(
        fault_env.docker.exec_run_split,
        spec.client_service,
        cmd,
        timeout=timeout_s,
        env=env,
    )
    if rc != 0:
        raise RuntimeError(
            f'{spec.client.value} ctl {args[:2]} failed (rc={rc}): '
            f'stdout={stdout[-600:]!r} stderr={stderr[-600:]!r}',
        )
    text_out = stdout.strip()
    if not text_out:
        raise RuntimeError(
            f'{spec.client.value} ctl {args[:2]} produced empty stdout (stderr={stderr[-400:]!r})',
        )
    try:
        return json.loads(text_out)
    except json.JSONDecodeError:
        lines = [line.strip() for line in text_out.splitlines() if line.strip()]
        if lines:
            return json.loads(lines[-1])
        raise


async def _verify_client_backends_gone(
    db_url: str,
    opened_app_names: list[str],
    cleanup_errors: list[str],
    *,
    label: str,
) -> None:
    for app_name in dict.fromkeys(opened_app_names):
        try:
            gone = await asyncio.to_thread(
                wait_app_backends_gone,
                db_url,
                application_name=app_name,
                timeout_s=BACKEND_GONE_TIMEOUT_S,
            )
            if not gone:
                cleanup_errors.append(f'{label}: leftover backend still active for {app_name!r}')
        except _OPERATIONAL_ERRORS as exc:
            cleanup_errors.append(
                f'{label}: backend cleanup check failed for {app_name!r}: {type(exc).__name__}: {exc}',
            )


async def _client_list_task_ids(
    fault_env: FaultEnv,
    spec: ClientSpec,
    task_name: str,
) -> set[str]:
    payload = await _client_ctl_json(fault_env, spec, ['list-task-ids', task_name])
    return {str(tid) for tid in payload.get('task_ids', [])}


async def _run_gated_client_tx(
    fault_env: FaultEnv,
    spec: ClientSpec,
    *,
    ctl_args: list[str],
    run_id: str,
    ready_marker: str,
    commit_gate: str,
    on_open: Callable[[dict[str, Any]], Awaitable[None]],
) -> dict[str, Any]:
    """Launch a client ``send-in-tx`` or ``rerun-in-tx`` ctl command, run ``on_open`` while the
    caller transaction is open and paused at ``commit_gate``, then release ``commit_gate`` and
    return the ctl JSON outcome."""
    tx_task = asyncio.create_task(
        _client_ctl_json(fault_env, spec, ctl_args, timeout_s=CTL_TX_TIMEOUT_S),
    )
    try:
        marker: dict[str, Any] | None = None
        deadline = time.monotonic() + CTL_TX_OPEN_TIMEOUT_S
        while time.monotonic() < deadline:
            marker = fault_env.read_marker_if_exists(run_id, ready_marker)
            if marker is not None:
                break
            if tx_task.done():
                # Surface the ctl error immediately instead of waiting for marker timeout.
                early = await tx_task
                raise RuntimeError(
                    f'{spec.client.value} ctl exited before writing marker {ready_marker!r}: {early!r}',
                )
            await asyncio.sleep(0.05)
        if marker is None:
            raise TimeoutError(
                f'Marker {ready_marker!r} for run {run_id!r} did not appear within {CTL_TX_OPEN_TIMEOUT_S}s',
            )
        await on_open(marker)
    except BaseException:
        fault_env.write_gate(run_id, commit_gate)
        if not tx_task.done():
            try:
                await asyncio.wait_for(tx_task, timeout=5.0)
            except BaseException:
                tx_task.cancel()
                await asyncio.gather(tx_task, return_exceptions=True)
        else:
            await asyncio.gather(tx_task, return_exceptions=True)
        raise
    fault_env.write_gate(run_id, commit_gate)
    return dict(await tx_task)


async def _run_l47_client_driver_row(
    fault_env: FaultEnv,
    *,
    row_id: str,
    client: L37Client,
    driver: ClientDriverName,
) -> None:
    started = time.monotonic()
    spec = _build_client_spec(fault_env, client)
    fault_label = f'Upstream reset_peer on COMMIT after send_in ({spec.display_name} {driver}) before server receives COMMIT'
    invariant_label = 'Neither app row nor task survives uncommitted reset; CommandNotRecorded returned; retry commits both atomically and runs once'
    precondition_label = f'Caller writes app row + send_in in one {spec.display_name} {driver} transaction over producer-pg'

    if not _prepare_client_environment(
        fault_env,
        spec,
        row_id=row_id,
        fault_label=fault_label,
        invariant_label=invariant_label,
        precondition_label=precondition_label,
        started=started,
    ):
        return

    run_id = fault_env.new_run_id(f'l47_{client.value[:2]}_{driver[:3]}')
    tracked_task_ids: list[str] = []
    opened_app_names: list[str] = []
    cleanup_errors: list[str] = []
    setup_error: str | None = None
    post_fault_error: str | None = None
    active_exc: BaseException | None = None

    send_in_queued = False
    open_tx_command_not_recorded = False
    open_tx_order_count: int | None = None
    upstream_reset_toxic_active = False
    commit_connection_error = False
    commit_error_class: str | None = None
    backend_gone_after_drop = False
    command_id_parsed = False
    post_drop_order_count: int | None = None
    post_drop_command_not_recorded = False
    post_drop_task_count: int | None = None
    retry_send_in_queued = False
    retry_committed = False
    retry_operational_error: str | None = None
    retry_order_count: int | None = None
    retry_command_enqueued = False
    retry_task_count: int | None = None
    retry_task_completed = False
    retry_task_result_exact = False
    retry_task_attempts = 0
    replay_returned_same_id = False

    try:
        try:
            await _start_client_worker_ready(
                fault_env,
                spec,
                expected_task_ids=tracked_task_ids,
            )
        except _OPERATIONAL_ERRORS as exc:
            setup_error = f'{type(exc).__name__}: {exc}'

        if setup_error is None:
            try:
                order_key = f'l47_{client.value}_{driver}_{run_id}'
                idem_key = f'l47_key_{client.value}_{driver}_{run_id}'
                label = f'l47_{client.value}_{driver}_{run_id}'
                expected_value = f'l47_ok:{label}'
                app_name = f'fault_l47_{client.value[:2]}_{driver[:4]}_{run_id[-8:]}'
                toxic_name = f'l47_up_rst_{client.value}_{driver}'
                client_proxy_url = _derive_client_db_url(
                    fault_env.producer_proxy_db_url,
                    spec.db_name,
                    app_name,
                )
                before_ids = await _client_list_task_ids(fault_env, spec, 'fault_l47_send_in_echo')
                opened_app_names.append(app_name)
                cmd_text = ''

                async def _on_open(marker: dict[str, Any]) -> None:
                    nonlocal send_in_queued, open_tx_command_not_recorded
                    nonlocal open_tx_order_count, upstream_reset_toxic_active, cmd_text
                    send_in_queued = bool(marker.get('queued'))
                    cmd_text = str(marker.get('command_id') or '')
                    if send_in_queued and cmd_text:
                        open_res = await _client_ctl_json(
                            fault_env,
                            spec,
                            ['command-result', 'l47', cmd_text],
                        )
                        open_tx_command_not_recorded = (
                            bool(open_res.get('parsed')) and open_res.get('kind') == 'not_recorded'
                        )
                        open_tx_order_count = await asyncio.to_thread(
                            count_send_in_orders,
                            spec.direct_db_url,
                            order_key=order_key,
                        )
                    fault_env.mark_fault_injected(f'{row_id} upstream reset_peer before COMMIT')
                    upstream_reset_toxic_active = await asyncio.to_thread(
                        _install_reset_peer_proven,
                        fault_env,
                        toxic_name=toxic_name,
                        stream='upstream',
                    )

                try:
                    outcome1 = await _run_gated_client_tx(
                        fault_env,
                        spec,
                        ctl_args=[
                            'send-in-tx',
                            driver,
                            client_proxy_url,
                            app_name,
                            'l47',
                            order_key,
                            'false',
                            idem_key,
                            label,
                            run_id,
                            'attempt1_open.json',
                            'attempt1_commit_go',
                        ],
                        run_id=run_id,
                        ready_marker='attempt1_open.json',
                        commit_gate='attempt1_commit_go',
                        on_open=_on_open,
                    )
                    commit_connection_error = bool(outcome1.get('commit_connection_error'))
                    commit_error_class = outcome1.get('commit_error_class')
                finally:
                    await asyncio.to_thread(
                        _restore_producer_proxy_checked,
                        fault_env,
                        cleanup_errors,
                        label=f'{row_id} after upstream RST',
                    )

                backend_gone_after_drop = await asyncio.to_thread(
                    wait_app_backends_gone,
                    spec.direct_db_url,
                    application_name=app_name,
                    timeout_s=BACKEND_GONE_TIMEOUT_S,
                )
                post_drop_order_count = await asyncio.to_thread(
                    count_send_in_orders,
                    spec.direct_db_url,
                    order_key=order_key,
                )
                if cmd_text:
                    after_drop = await _client_ctl_json(
                        fault_env,
                        spec,
                        ['command-result', 'l47', cmd_text],
                    )
                    command_id_parsed = bool(after_drop.get('parsed'))
                    post_drop_command_not_recorded = (
                        command_id_parsed and after_drop.get('kind') == 'not_recorded'
                    )
                after_drop_ids = await _client_list_task_ids(fault_env, spec, 'fault_l47_send_in_echo')
                post_drop_task_count = len(after_drop_ids - before_ids)

                # Retry the full business transaction with the exact same order_key and idem_key.
                retry_app_name = f'fault_l47_r_{client.value[:2]}_{driver[:4]}_{run_id[-8:]}'
                opened_app_names.append(retry_app_name)
                retry_proxy_url = _derive_client_db_url(
                    fault_env.producer_proxy_db_url,
                    spec.db_name,
                    retry_app_name,
                )
                retry_outcome = await _client_ctl_json(
                    fault_env,
                    spec,
                    [
                        'send-in-tx',
                        driver,
                        retry_proxy_url,
                        retry_app_name,
                        'l47',
                        order_key,
                        'false',
                        idem_key,
                        label,
                        run_id,
                        '-',
                        '-',
                    ],
                    timeout_s=CTL_TX_TIMEOUT_S,
                )
                retry_send_in_queued = bool(retry_outcome.get('queued'))
                retry_committed = bool(retry_outcome.get('committed'))
                retry_cmd_text = str(retry_outcome.get('command_id') or '')
                if not retry_committed and bool(retry_outcome.get('commit_connection_error')):
                    retry_operational_error = str(retry_outcome.get('commit_error_detail') or 'commit error')

                retry_order_count = await asyncio.to_thread(
                    count_send_in_orders,
                    spec.direct_db_url,
                    order_key=order_key,
                )
                enqueued_tid: str | None = None
                if retry_cmd_text and retry_operational_error is None:
                    cmd_out = await _client_ctl_json(
                        fault_env,
                        spec,
                        ['command-result', 'l47', retry_cmd_text],
                    )
                    if (
                        bool(cmd_out.get('parsed'))
                        and cmd_out.get('kind') == 'enqueued'
                        and str(cmd_out.get('task_id')) == retry_cmd_text
                    ):
                        retry_command_enqueued = True
                        enqueued_tid = str(cmd_out['task_id'])

                if enqueued_tid is not None:
                    tracked_task_ids.append(enqueued_tid)
                    waited = await _client_ctl_json(
                        fault_env,
                        spec,
                        ['wait-tasks', str(TASK_TERMINAL_TIMEOUT_S), enqueued_tid],
                        timeout_s=TASK_TERMINAL_TIMEOUT_S + CTL_WAIT_TASKS_OVERHEAD_S,
                    )
                    detail = waited[0]
                    retry_task_completed = detail.get('status') == 'COMPLETED'
                    retry_task_attempts = len(detail.get('attempts', []))
                    res_read = await _client_ctl_json(
                        fault_env,
                        spec,
                        ['task-result', 'l47', enqueued_tid, str(RERUN_RESULT_WAIT_MS)],
                    )
                    retry_task_result_exact = (
                        bool(res_read.get('ok'))
                        and res_read.get('kind') == 'succeeded'
                        and res_read.get('value') == expected_value
                    )

                    # Keyed send_in replay check via caller transaction + plain keyed replay check.
                    replay_app_name = f'fault_l47_rp_{client.value[:2]}_{driver[:4]}_{run_id[-8:]}'
                    opened_app_names.append(replay_app_name)
                    replay_proxy_url = _derive_client_db_url(
                        fault_env.producer_proxy_db_url,
                        spec.db_name,
                        replay_app_name,
                    )
                    replay_tx = await _client_ctl_json(
                        fault_env,
                        spec,
                        [
                            'send-in-tx',
                            driver,
                            replay_proxy_url,
                            replay_app_name,
                            'l47',
                            '-',
                            'false',
                            idem_key,
                            label,
                            run_id,
                            '-',
                            '-',
                        ],
                        timeout_s=CTL_TX_TIMEOUT_S,
                    )
                    replay_cmd_text = str(replay_tx.get('command_id') or '')
                    if bool(replay_tx.get('committed')) and replay_cmd_text:
                        replay_out = await _client_ctl_json(
                            fault_env,
                            spec,
                            ['command-result', 'l47', replay_cmd_text],
                        )
                        keyed_probe = await _client_ctl_json(
                            fault_env,
                            spec,
                            ['send-echo-keyed', 'l47', idem_key, label],
                        )
                        replay_returned_same_id = (
                            bool(replay_out.get('parsed'))
                            and replay_out.get('kind') == 'key_replayed'
                            and str(replay_out.get('task_id')) == enqueued_tid
                            and str(keyed_probe.get('task_id')) == enqueued_tid
                        )

                after_retry_ids = await _client_list_task_ids(fault_env, spec, 'fault_l47_send_in_echo')
                retry_task_count = len(after_retry_ids - before_ids)
                tracked_task_ids.extend(sorted(after_retry_ids - before_ids))
            except _OPERATIONAL_ERRORS as exc:
                post_fault_error = f'{type(exc).__name__}: {exc}'
    except BaseException as exc:
        active_exc = exc
        raise
    finally:
        await asyncio.to_thread(
            _restore_producer_proxy_checked,
            fault_env,
            cleanup_errors,
            label=f'{row_id} finally',
        )
        await _verify_client_backends_gone(
            spec.direct_db_url,
            opened_app_names,
            cleanup_errors,
            label=row_id,
        )
        if active_exc is not None:
            try:
                fault_env.docker.ensure_stopped(spec.worker_service)
            except _OPERATIONAL_ERRORS:
                pass
            _stop_client_helper(fault_env, spec, active_exc=active_exc)

    obs = L47Observation(
        driver=driver,
        send_in_queued=send_in_queued,
        open_tx_command_not_recorded=open_tx_command_not_recorded,
        open_tx_order_count=open_tx_order_count,
        upstream_reset_toxic_active=upstream_reset_toxic_active,
        commit_connection_error=commit_connection_error,
        backend_gone_after_drop=backend_gone_after_drop,
        command_id_parsed=command_id_parsed,
        post_drop_order_count=post_drop_order_count,
        post_drop_command_not_recorded=post_drop_command_not_recorded,
        post_drop_task_count=post_drop_task_count,
        retry_send_in_queued=retry_send_in_queued,
        retry_committed=retry_committed,
        retry_operational_error=retry_operational_error,
        retry_order_count=retry_order_count,
        retry_command_enqueued=retry_command_enqueued,
        retry_task_count=retry_task_count,
        retry_task_completed=retry_task_completed,
        retry_task_result_exact=retry_task_result_exact,
        retry_task_attempts=retry_task_attempts,
        replay_returned_same_id=replay_returned_same_id,
        setup_failed=setup_error is not None,
        post_fault_error=post_fault_error,
    )
    decision = decide_l47_verdict(obs)

    reason_suffix = f' [reason={decision.reason}]' if decision.reason else ''
    if setup_error is not None:
        summary = f'SETUP_FAILED: {setup_error}{reason_suffix}'
    elif post_fault_error is not None:
        summary = f'INCONCLUSIVE (post-fault harness error): {post_fault_error}{reason_suffix}'
    elif retry_operational_error is not None:
        summary = f'INCONCLUSIVE (retry connection error): {retry_operational_error}{reason_suffix}'
    else:
        summary = (
            f'{spec.display_name} ({driver}): upstream_rst={upstream_reset_toxic_active} '
            f'commit_err={commit_error_class} '
            f'drop(orders={post_drop_order_count},not_rec={post_drop_command_not_recorded},'
            f'tasks={post_drop_task_count}) -> '
            f'retry(orders={retry_order_count},enq={retry_command_enqueued},'
            f'tasks={retry_task_count},done={retry_task_completed},'
            f'att={retry_task_attempts},replay={replay_returned_same_id}){reason_suffix}'
        )
    if cleanup_errors:
        summary = f'{summary}; cleanup_errors={cleanup_errors}'

    record = RowRecord(
        row=row_id,
        fault=fault_label,
        invariant=invariant_label,
        clients=f'{spec.display_name} ({driver})',
        precondition=precondition_label,
        verdict=decision.verdict,
        calibrated=False,
        summary=summary,
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        doc_limit_ref=decision.doc_limit_ref,
        metrics={
            'client': spec.client.value,
            'driver': driver,
            'verdict_reason': decision.reason,
            'setup_error': setup_error,
            'post_fault_error': post_fault_error,
            'retry_operational_error': retry_operational_error,
            'send_in_queued': send_in_queued,
            'open_tx_command_not_recorded': open_tx_command_not_recorded,
            'open_tx_order_count': open_tx_order_count,
            'upstream_reset_toxic_active': upstream_reset_toxic_active,
            'commit_connection_error': commit_connection_error,
            'commit_error_class': commit_error_class,
            'backend_gone_after_drop': backend_gone_after_drop,
            'command_id_parsed': command_id_parsed,
            'post_drop_order_count': post_drop_order_count,
            'post_drop_command_not_recorded': post_drop_command_not_recorded,
            'post_drop_task_count': post_drop_task_count,
            'retry_order_count': retry_order_count,
            'retry_command_enqueued': retry_command_enqueued,
            'retry_task_count': retry_task_count,
            'retry_task_completed': retry_task_completed,
            'retry_task_result_exact': retry_task_result_exact,
            'retry_task_attempts': retry_task_attempts,
            'replay_returned_same_id': replay_returned_same_id,
            'cleanup_errors': cleanup_errors,
        },
    )
    try:
        await _finalize_client_row(
            fault_env,
            spec,
            record=record,
            expected_task_ids=sorted(set(tracked_task_ids)),
        )
    finally:
        _stop_client_helper(fault_env, spec, active_exc=active_exc)
    if cleanup_errors:
        pytest.fail(f'{row_id} cleanup errors beside verdict {record.verdict.value}: {cleanup_errors}')


async def _run_l48_send_in_client_driver_row(
    fault_env: FaultEnv,
    *,
    row_id: str,
    client: L37Client,
    driver: ClientDriverName,
) -> None:
    started = time.monotonic()
    spec = _build_client_spec(fault_env, client)
    fault_label = (
        f'Downstream reset_peer on COMMIT after send_in ({spec.display_name} {driver}) + paired '
        f'upstream reset_peer uncommitted control (toxic firing inferred from active toxic + '
        f'COMMIT connection error + committed pre-retry order row)'
    )
    invariant_label = (
        'command_result(parse_command_id) recovers TaskEnqueued after lost COMMIT reply; '
        'keyed retry replays TaskKeyReplayed producing one task per key; '
        'uncommitted control returns CommandNotRecorded'
    )
    precondition_label = (
        f'Caller persists command_id and uses idempotency_key in {spec.display_name} {driver} '
        f'transaction over producer-pg'
    )

    if not _prepare_client_environment(
        fault_env,
        spec,
        row_id=row_id,
        fault_label=fault_label,
        invariant_label=invariant_label,
        precondition_label=precondition_label,
        started=started,
    ):
        return

    run_id = fault_env.new_run_id(f'l48s_{client.value[:2]}_{driver[:3]}')
    tracked_task_ids: list[str] = []
    opened_app_names: list[str] = []
    cleanup_errors: list[str] = []
    setup_error: str | None = None
    post_fault_error: str | None = None
    active_exc: BaseException | None = None

    send_in_queued = False
    downstream_reset_toxic_active = False
    commit_connection_error = False
    commit_error_class: str | None = None
    backend_gone_after_rst = False
    command_id_parsed = False
    pre_retry_order_count: int | None = None
    post_rst_command_enqueued = False
    retry_send_in_queued = False
    retry_committed = False
    retry_operational_error: str | None = None
    retry_command_replayed_same_id = False
    final_task_count: int | None = None
    task_completed = False
    task_result_exact = False
    task_attempts = 0

    control_send_in_queued = False
    control_upstream_reset_toxic_active = False
    control_commit_connection_error = False
    control_backend_gone = False
    control_command_id_parsed = False
    control_order_count: int | None = None
    control_command_not_recorded = False
    control_task_count: int | None = None

    try:
        try:
            await _start_client_worker_ready(
                fault_env,
                spec,
                expected_task_ids=tracked_task_ids,
            )
        except _OPERATIONAL_ERRORS as exc:
            setup_error = f'{type(exc).__name__}: {exc}'

        if setup_error is None:
            try:
                order_key = f'l48s_{client.value}_{driver}_{run_id}'
                idem_key = f'l48s_key_{client.value}_{driver}_{run_id}'
                label = f'l48s_{client.value}_{driver}_{run_id}'
                expected_value = f'l48_send_in_ok:{label}'
                app_name = f'fault_l48s_{client.value[:2]}_{driver[:4]}_{run_id[-8:]}'
                toxic_name = f'l48s_dn_rst_{client.value}_{driver}'
                client_proxy_url = _derive_client_db_url(
                    fault_env.producer_proxy_db_url,
                    spec.db_name,
                    app_name,
                )
                before_ids = await _client_list_task_ids(fault_env, spec, 'fault_l48_send_in_echo')
                opened_app_names.append(app_name)
                cmd_text = ''

                async def _on_open_downstream(marker: dict[str, Any]) -> None:
                    nonlocal send_in_queued, downstream_reset_toxic_active, cmd_text
                    send_in_queued = bool(marker.get('queued'))
                    cmd_text = str(marker.get('command_id') or '')
                    fault_env.mark_fault_injected(f'{row_id} downstream reset_peer on COMMIT')
                    downstream_reset_toxic_active = await asyncio.to_thread(
                        _install_reset_peer_proven,
                        fault_env,
                        toxic_name=toxic_name,
                        stream='downstream',
                    )

                try:
                    outcome1 = await _run_gated_client_tx(
                        fault_env,
                        spec,
                        ctl_args=[
                            'send-in-tx',
                            driver,
                            client_proxy_url,
                            app_name,
                            'l48_send_in',
                            order_key,
                            'false',
                            idem_key,
                            label,
                            run_id,
                            'dn_open.json',
                            'dn_commit_go',
                        ],
                        run_id=run_id,
                        ready_marker='dn_open.json',
                        commit_gate='dn_commit_go',
                        on_open=_on_open_downstream,
                    )
                    commit_connection_error = bool(outcome1.get('commit_connection_error'))
                    commit_error_class = outcome1.get('commit_error_class')
                finally:
                    await asyncio.to_thread(
                        _restore_producer_proxy_checked,
                        fault_env,
                        cleanup_errors,
                        label=f'{row_id} after downstream RST',
                    )

                backend_gone_after_rst = await asyncio.to_thread(
                    wait_app_backends_gone,
                    spec.direct_db_url,
                    application_name=app_name,
                    timeout_s=BACKEND_GONE_TIMEOUT_S,
                )
                pre_retry_order_count = await asyncio.to_thread(
                    count_send_in_orders,
                    spec.direct_db_url,
                    order_key=order_key,
                )
                first_tid: str | None = None
                if cmd_text:
                    post_rst = await _client_ctl_json(
                        fault_env,
                        spec,
                        ['command-result', 'l48_send_in', cmd_text],
                    )
                    command_id_parsed = bool(post_rst.get('parsed'))
                    if (
                        command_id_parsed
                        and post_rst.get('kind') == 'enqueued'
                        and str(post_rst.get('task_id')) == cmd_text
                    ):
                        post_rst_command_enqueued = True
                        first_tid = str(post_rst['task_id'])

                # Retry business tx with ON CONFLICT DO NOTHING and the same idempotency_key.
                retry_app_name = f'fault_l48s_r_{client.value[:2]}_{driver[:4]}_{run_id[-8:]}'
                opened_app_names.append(retry_app_name)
                retry_proxy_url = _derive_client_db_url(
                    fault_env.producer_proxy_db_url,
                    spec.db_name,
                    retry_app_name,
                )
                retry_outcome = await _client_ctl_json(
                    fault_env,
                    spec,
                    [
                        'send-in-tx',
                        driver,
                        retry_proxy_url,
                        retry_app_name,
                        'l48_send_in',
                        order_key,
                        'true',
                        idem_key,
                        label,
                        run_id,
                        '-',
                        '-',
                    ],
                    timeout_s=CTL_TX_TIMEOUT_S,
                )
                retry_send_in_queued = bool(retry_outcome.get('queued'))
                retry_committed = bool(retry_outcome.get('committed'))
                retry_cmd_text = str(retry_outcome.get('command_id') or '')
                if not retry_committed and bool(retry_outcome.get('commit_connection_error')):
                    retry_operational_error = str(retry_outcome.get('commit_error_detail') or 'commit error')

                if retry_cmd_text and first_tid is not None and retry_operational_error is None:
                    retry_res = await _client_ctl_json(
                        fault_env,
                        spec,
                        ['command-result', 'l48_send_in', retry_cmd_text],
                    )
                    keyed_probe = await _client_ctl_json(
                        fault_env,
                        spec,
                        ['send-echo-keyed', 'l48_send_in', idem_key, label],
                    )
                    retry_command_replayed_same_id = (
                        bool(retry_res.get('parsed'))
                        and retry_res.get('kind') == 'key_replayed'
                        and str(retry_res.get('task_id')) == first_tid
                        and str(keyed_probe.get('task_id')) == first_tid
                    )

                if first_tid is not None:
                    tracked_task_ids.append(first_tid)
                    waited = await _client_ctl_json(
                        fault_env,
                        spec,
                        ['wait-tasks', str(TASK_TERMINAL_TIMEOUT_S), first_tid],
                        timeout_s=TASK_TERMINAL_TIMEOUT_S + CTL_WAIT_TASKS_OVERHEAD_S,
                    )
                    detail = waited[0]
                    task_completed = detail.get('status') == 'COMPLETED'
                    task_attempts = len(detail.get('attempts', []))
                    res_read = await _client_ctl_json(
                        fault_env,
                        spec,
                        ['task-result', 'l48_send_in', first_tid, str(RERUN_RESULT_WAIT_MS)],
                    )
                    task_result_exact = (
                        bool(res_read.get('ok'))
                        and res_read.get('kind') == 'succeeded'
                        and res_read.get('value') == expected_value
                    )

                after_ids = await _client_list_task_ids(fault_env, spec, 'fault_l48_send_in_echo')
                final_task_count = len(after_ids - before_ids)
                tracked_task_ids.extend(sorted(after_ids - before_ids))

                # Paired per-driver uncommitted control: upstream reset_peer -> CommandNotRecorded.
                ctrl_before_ids = await _client_list_task_ids(fault_env, spec, 'fault_l48_send_in_echo')
                ctrl_order_key = f'l48s_ctrl_{client.value}_{driver}_{run_id}'
                ctrl_idem_key = f'l48s_ctrl_key_{client.value}_{driver}_{run_id}'
                ctrl_label = f'l48s_ctrl_{client.value}_{driver}_{run_id}'
                ctrl_app_name = f'fault_l48sc_{client.value[:2]}_{driver[:4]}_{run_id[-8:]}'
                ctrl_toxic_name = f'l48s_ctrl_up_{client.value}_{driver}'
                ctrl_proxy_url = _derive_client_db_url(
                    fault_env.producer_proxy_db_url,
                    spec.db_name,
                    ctrl_app_name,
                )
                opened_app_names.append(ctrl_app_name)
                ctrl_cmd_text = ''

                async def _on_open_ctrl(marker: dict[str, Any]) -> None:
                    nonlocal control_send_in_queued, control_upstream_reset_toxic_active, ctrl_cmd_text
                    control_send_in_queued = bool(marker.get('queued'))
                    ctrl_cmd_text = str(marker.get('command_id') or '')
                    control_upstream_reset_toxic_active = await asyncio.to_thread(
                        _install_reset_peer_proven,
                        fault_env,
                        toxic_name=ctrl_toxic_name,
                        stream='upstream',
                    )

                try:
                    ctrl_outcome = await _run_gated_client_tx(
                        fault_env,
                        spec,
                        ctl_args=[
                            'send-in-tx',
                            driver,
                            ctrl_proxy_url,
                            ctrl_app_name,
                            'l48_send_in',
                            ctrl_order_key,
                            'false',
                            ctrl_idem_key,
                            ctrl_label,
                            run_id,
                            'ctrl_open.json',
                            'ctrl_commit_go',
                        ],
                        run_id=run_id,
                        ready_marker='ctrl_open.json',
                        commit_gate='ctrl_commit_go',
                        on_open=_on_open_ctrl,
                    )
                    control_commit_connection_error = bool(ctrl_outcome.get('commit_connection_error'))
                finally:
                    await asyncio.to_thread(
                        _restore_producer_proxy_checked,
                        fault_env,
                        cleanup_errors,
                        label=f'{row_id} control',
                    )

                control_backend_gone = await asyncio.to_thread(
                    wait_app_backends_gone,
                    spec.direct_db_url,
                    application_name=ctrl_app_name,
                    timeout_s=BACKEND_GONE_TIMEOUT_S,
                )
                control_order_count = await asyncio.to_thread(
                    count_send_in_orders,
                    spec.direct_db_url,
                    order_key=ctrl_order_key,
                )
                if ctrl_cmd_text:
                    ctrl_res = await _client_ctl_json(
                        fault_env,
                        spec,
                        ['command-result', 'l48_send_in', ctrl_cmd_text],
                    )
                    control_command_id_parsed = bool(ctrl_res.get('parsed'))
                    control_command_not_recorded = (
                        control_command_id_parsed and ctrl_res.get('kind') == 'not_recorded'
                    )
                ctrl_after_ids = await _client_list_task_ids(fault_env, spec, 'fault_l48_send_in_echo')
                control_task_count = len(ctrl_after_ids - ctrl_before_ids)
            except _OPERATIONAL_ERRORS as exc:
                post_fault_error = f'{type(exc).__name__}: {exc}'
    except BaseException as exc:
        active_exc = exc
        raise
    finally:
        await asyncio.to_thread(
            _restore_producer_proxy_checked,
            fault_env,
            cleanup_errors,
            label=f'{row_id} finally',
        )
        await _verify_client_backends_gone(
            spec.direct_db_url,
            opened_app_names,
            cleanup_errors,
            label=row_id,
        )
        if active_exc is not None:
            try:
                fault_env.docker.ensure_stopped(spec.worker_service)
            except _OPERATIONAL_ERRORS:
                pass
            _stop_client_helper(fault_env, spec, active_exc=active_exc)

    obs = L48SendInObservation(
        driver=driver,
        send_in_queued=send_in_queued,
        downstream_reset_toxic_active=downstream_reset_toxic_active,
        commit_connection_error=commit_connection_error,
        backend_gone_after_rst=backend_gone_after_rst,
        command_id_parsed=command_id_parsed,
        pre_retry_order_count=pre_retry_order_count,
        post_rst_command_enqueued=post_rst_command_enqueued,
        retry_send_in_queued=retry_send_in_queued,
        retry_committed=retry_committed,
        retry_operational_error=retry_operational_error,
        retry_command_replayed_same_id=retry_command_replayed_same_id,
        final_task_count=final_task_count,
        task_completed=task_completed,
        task_result_exact=task_result_exact,
        task_attempts=task_attempts,
        control_send_in_queued=control_send_in_queued,
        control_upstream_reset_toxic_active=control_upstream_reset_toxic_active,
        control_commit_connection_error=control_commit_connection_error,
        control_backend_gone=control_backend_gone,
        control_command_id_parsed=control_command_id_parsed,
        control_order_count=control_order_count,
        control_command_not_recorded=control_command_not_recorded,
        control_task_count=control_task_count,
        setup_failed=setup_error is not None,
        post_fault_error=post_fault_error,
    )
    decision = decide_l48_send_in_verdict(obs)

    reason_suffix = f' [reason={decision.reason}]' if decision.reason else ''
    if setup_error is not None:
        summary = f'SETUP_FAILED: {setup_error}{reason_suffix}'
    elif post_fault_error is not None:
        summary = f'INCONCLUSIVE (post-fault harness error): {post_fault_error}{reason_suffix}'
    elif retry_operational_error is not None:
        summary = f'INCONCLUSIVE (retry connection error): {retry_operational_error}{reason_suffix}'
    else:
        summary = (
            f'{spec.display_name} ({driver}): downstream_rst={downstream_reset_toxic_active} '
            f'commit_err={commit_error_class} pre_orders={pre_retry_order_count} '
            f'post_rst_enq={post_rst_command_enqueued} retry_replay={retry_command_replayed_same_id} '
            f'tasks={final_task_count} done={task_completed} att={task_attempts}; '
            f'ctrl(orders={control_order_count},not_rec={control_command_not_recorded},'
            f'tasks={control_task_count}){reason_suffix}'
        )
    if cleanup_errors:
        summary = f'{summary}; cleanup_errors={cleanup_errors}'

    record = RowRecord(
        row=row_id,
        fault=fault_label,
        invariant=invariant_label,
        clients=f'{spec.display_name} ({driver})',
        precondition=precondition_label,
        verdict=decision.verdict,
        calibrated=False,
        summary=summary,
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        doc_limit_ref=decision.doc_limit_ref,
        metrics={
            'client': spec.client.value,
            'driver': driver,
            'verdict_reason': decision.reason,
            'setup_error': setup_error,
            'post_fault_error': post_fault_error,
            'retry_operational_error': retry_operational_error,
            'downstream_reset_toxic_active': downstream_reset_toxic_active,
            'commit_connection_error': commit_connection_error,
            'commit_error_class': commit_error_class,
            'backend_gone_after_rst': backend_gone_after_rst,
            'pre_retry_order_count': pre_retry_order_count,
            'post_rst_command_enqueued': post_rst_command_enqueued,
            'retry_command_replayed_same_id': retry_command_replayed_same_id,
            'final_task_count': final_task_count,
            'task_completed': task_completed,
            'task_result_exact': task_result_exact,
            'task_attempts': task_attempts,
            'control': {
                'upstream_reset_toxic_active': control_upstream_reset_toxic_active,
                'commit_connection_error': control_commit_connection_error,
                'backend_gone': control_backend_gone,
                'order_count': control_order_count,
                'command_not_recorded': control_command_not_recorded,
                'task_count': control_task_count,
            },
            'cleanup_errors': cleanup_errors,
        },
    )
    try:
        await _finalize_client_row(
            fault_env,
            spec,
            record=record,
            expected_task_ids=sorted(set(tracked_task_ids)),
        )
    finally:
        _stop_client_helper(fault_env, spec, active_exc=active_exc)
    if cleanup_errors:
        pytest.fail(f'{row_id} cleanup errors beside verdict {record.verdict.value}: {cleanup_errors}')


async def _run_l48_rerun_in_client_driver_row(
    fault_env: FaultEnv,
    *,
    row_id: str,
    client: L37Client,
    driver: ClientDriverName,
) -> None:
    started = time.monotonic()
    spec = _build_client_spec(fault_env, client)
    fault_label = (
        f'Downstream reset_peer on COMMIT after rerun_task_in ({spec.display_name} {driver}) + '
        f'paired upstream reset_peer uncommitted control (toxic firing inferred from active toxic + '
        f'COMMIT connection error + committed pre-retry order row)'
    )
    invariant_label = (
        'command_result(parse_rerun_command_id) recovers RerunEnqueued after lost COMMIT reply; '
        'keyed retry replays RerunKeyReplayed producing one rerun per key; rerun executes to '
        'COMPLETED; uncommitted control returns CommandNotRecorded'
    )
    precondition_label = (
        f'Source task failed with {RERUN_SEED_ERROR_CODE} under retain_rerun_input_default=True; '
        f'caller persists command_id and uses idempotency_key in {spec.display_name} {driver} transaction'
    )

    if not _prepare_client_environment(
        fault_env,
        spec,
        row_id=row_id,
        fault_label=fault_label,
        invariant_label=invariant_label,
        precondition_label=precondition_label,
        started=started,
    ):
        return

    run_id = fault_env.new_run_id(f'l48r_{client.value[:2]}_{driver[:3]}')
    tracked_task_ids: list[str] = []
    opened_app_names: list[str] = []
    cleanup_errors: list[str] = []
    setup_error: str | None = None
    post_fault_error: str | None = None
    active_exc: BaseException | None = None

    source_failed_with_seed_error = False
    rerun_in_queued = False
    downstream_reset_toxic_active = False
    commit_connection_error = False
    commit_error_class: str | None = None
    backend_gone_after_rst = False
    command_id_parsed = False
    pre_retry_order_count: int | None = None
    post_rst_rerun_enqueued = False
    retry_rerun_in_queued = False
    retry_committed = False
    retry_operational_error: str | None = None
    retry_command_replayed_same_id = False
    final_task_count_delta: int | None = None
    rerun_task_completed = False
    rerun_task_result_exact = False
    rerun_task_attempts = 0

    control_source_failed_with_seed_error = False
    control_rerun_in_queued = False
    control_upstream_reset_toxic_active = False
    control_commit_connection_error = False
    control_backend_gone = False
    control_command_id_parsed = False
    control_order_count: int | None = None
    control_command_not_recorded = False
    control_unexpected_task_count: int | None = None

    try:
        try:
            await _start_client_worker_ready(
                fault_env,
                spec,
                expected_task_ids=tracked_task_ids,
            )
        except _OPERATIONAL_ERRORS as exc:
            setup_error = f'{type(exc).__name__}: {exc}'

        if setup_error is None:
            async def _seed_failed_source(*, case_id: str, label: str) -> tuple[str, bool]:
                sent = await _client_ctl_json(
                    fault_env,
                    spec,
                    ['send-l48-rerun-source', run_id, case_id, label],
                    env={'FAULT_RETAIN_RERUN_INPUT': '1'},
                )
                src_tid = str(sent['task_id'])
                tracked_task_ids.append(src_tid)
                waited = await _client_ctl_json(
                    fault_env,
                    spec,
                    ['wait-tasks', str(TASK_TERMINAL_TIMEOUT_S), src_tid],
                    timeout_s=TASK_TERMINAL_TIMEOUT_S + CTL_WAIT_TASKS_OVERHEAD_S,
                )
                src_detail = waited[0]
                failed_ok = (
                    src_detail.get('status') == 'FAILED'
                    and src_detail.get('error_code') == RERUN_SEED_ERROR_CODE
                )
                return src_tid, failed_ok

            try:
                case_id = f'l48r_{client.value}_{driver}'
                label = f'l48r_{client.value}_{driver}_{run_id}'
                order_key = f'l48r_ord_{client.value}_{driver}_{run_id}'
                idem_key = f'l48r_key_{client.value}_{driver}_{run_id}'
                app_name = f'fault_l48r_{client.value[:2]}_{driver[:4]}_{run_id[-8:]}'
                toxic_name = f'l48r_dn_rst_{client.value}_{driver}'
                expected_rerun_value = f'l48_rerun_ok:{label}'
                client_proxy_url = _derive_client_db_url(
                    fault_env.producer_proxy_db_url,
                    spec.db_name,
                    app_name,
                )

                before_ids = await _client_list_task_ids(fault_env, spec, 'fault_l48_rerun_source')
                source_task_id, source_failed_with_seed_error = await _seed_failed_source(
                    case_id=case_id,
                    label=label,
                )
                opened_app_names.append(app_name)
                cmd_text = ''

                async def _on_open_downstream(marker: dict[str, Any]) -> None:
                    nonlocal rerun_in_queued, downstream_reset_toxic_active, cmd_text
                    rerun_in_queued = bool(marker.get('queued'))
                    cmd_text = str(marker.get('command_id') or '')
                    fault_env.mark_fault_injected(f'{row_id} downstream reset_peer on COMMIT')
                    downstream_reset_toxic_active = await asyncio.to_thread(
                        _install_reset_peer_proven,
                        fault_env,
                        toxic_name=toxic_name,
                        stream='downstream',
                    )

                try:
                    outcome1 = await _run_gated_client_tx(
                        fault_env,
                        spec,
                        ctl_args=[
                            'rerun-in-tx',
                            driver,
                            client_proxy_url,
                            app_name,
                            source_task_id,
                            order_key,
                            'false',
                            idem_key,
                            run_id,
                            'dn_open.json',
                            'dn_commit_go',
                        ],
                        run_id=run_id,
                        ready_marker='dn_open.json',
                        commit_gate='dn_commit_go',
                        on_open=_on_open_downstream,
                    )
                    commit_connection_error = bool(outcome1.get('commit_connection_error'))
                    commit_error_class = outcome1.get('commit_error_class')
                finally:
                    await asyncio.to_thread(
                        _restore_producer_proxy_checked,
                        fault_env,
                        cleanup_errors,
                        label=f'{row_id} after downstream RST',
                    )

                backend_gone_after_rst = await asyncio.to_thread(
                    wait_app_backends_gone,
                    spec.direct_db_url,
                    application_name=app_name,
                    timeout_s=BACKEND_GONE_TIMEOUT_S,
                )
                pre_retry_order_count = await asyncio.to_thread(
                    count_send_in_orders,
                    spec.direct_db_url,
                    order_key=order_key,
                )
                first_rerun_tid: str | None = None
                if cmd_text:
                    post_rst = await _client_ctl_json(
                        fault_env,
                        spec,
                        ['command-result', 'l48_rerun', cmd_text],
                    )
                    command_id_parsed = bool(post_rst.get('parsed'))
                    if (
                        command_id_parsed
                        and post_rst.get('kind') == 'rerun_enqueued'
                        and str(post_rst.get('task_id')) == cmd_text
                        and str(post_rst.get('source_task_id')) == source_task_id
                        and str(post_rst.get('rerun_root_task_id')) == source_task_id
                    ):
                        post_rst_rerun_enqueued = True
                        first_rerun_tid = str(post_rst['task_id'])

                # Retry caller transaction with ON CONFLICT DO NOTHING and the same idempotency_key.
                retry_app_name = f'fault_l48r_r_{client.value[:2]}_{driver[:4]}_{run_id[-8:]}'
                opened_app_names.append(retry_app_name)
                retry_proxy_url = _derive_client_db_url(
                    fault_env.producer_proxy_db_url,
                    spec.db_name,
                    retry_app_name,
                )
                retry_tx = await _client_ctl_json(
                    fault_env,
                    spec,
                    [
                        'rerun-in-tx',
                        driver,
                        retry_proxy_url,
                        retry_app_name,
                        source_task_id,
                        order_key,
                        'true',
                        idem_key,
                        run_id,
                        '-',
                        '-',
                    ],
                    timeout_s=CTL_TX_TIMEOUT_S,
                )
                retry_rerun_in_queued = bool(retry_tx.get('queued'))
                retry_committed = bool(retry_tx.get('committed'))
                retry_cmd_text = str(retry_tx.get('command_id') or '')
                if not retry_committed and bool(retry_tx.get('commit_connection_error')):
                    retry_operational_error = str(retry_tx.get('commit_error_detail') or 'commit error')

                if retry_cmd_text and first_rerun_tid is not None and retry_operational_error is None:
                    retry_out = await _client_ctl_json(
                        fault_env,
                        spec,
                        ['command-result', 'l48_rerun', retry_cmd_text],
                    )
                    retry_command_replayed_same_id = (
                        bool(retry_out.get('parsed'))
                        and retry_out.get('kind') == 'rerun_key_replayed'
                        and str(retry_out.get('task_id')) == first_rerun_tid
                    )

                if first_rerun_tid is not None:
                    tracked_task_ids.append(first_rerun_tid)
                    waited = await _client_ctl_json(
                        fault_env,
                        spec,
                        ['wait-tasks', str(TASK_TERMINAL_TIMEOUT_S), first_rerun_tid],
                        timeout_s=TASK_TERMINAL_TIMEOUT_S + CTL_WAIT_TASKS_OVERHEAD_S,
                    )
                    rerun_detail = waited[0]
                    rerun_task_completed = rerun_detail.get('status') == 'COMPLETED'
                    rerun_task_attempts = len(rerun_detail.get('attempts', []))
                    rerun_read = await _client_ctl_json(
                        fault_env,
                        spec,
                        ['task-result', 'l48_rerun', first_rerun_tid, str(RERUN_RESULT_WAIT_MS)],
                    )
                    rerun_task_result_exact = (
                        bool(rerun_read.get('ok'))
                        and rerun_read.get('kind') == 'succeeded'
                        and rerun_read.get('value') == expected_rerun_value
                    )

                after_ids = await _client_list_task_ids(fault_env, spec, 'fault_l48_rerun_source')
                final_task_count_delta = len(after_ids - before_ids)
                tracked_task_ids.extend(sorted(after_ids - before_ids))

                # Paired per-driver uncommitted control: upstream reset_peer -> CommandNotRecorded.
                ctrl_before_ids = await _client_list_task_ids(fault_env, spec, 'fault_l48_rerun_source')
                ctrl_source_id, control_source_failed_with_seed_error = await _seed_failed_source(
                    case_id=f'l48r_ctrl_{client.value}_{driver}',
                    label=f'ctrl_{client.value}_{driver}_{run_id}',
                )
                ctrl_order_key = f'l48r_ctrl_ord_{client.value}_{driver}_{run_id}'
                ctrl_idem_key = f'l48r_ctrl_key_{client.value}_{driver}_{run_id}'
                ctrl_app_name = f'fault_l48rc_{client.value[:2]}_{driver[:4]}_{run_id[-8:]}'
                ctrl_toxic_name = f'l48r_ctrl_up_{client.value}_{driver}'
                ctrl_proxy_url = _derive_client_db_url(
                    fault_env.producer_proxy_db_url,
                    spec.db_name,
                    ctrl_app_name,
                )
                opened_app_names.append(ctrl_app_name)
                ctrl_cmd_text = ''

                async def _on_open_ctrl(marker: dict[str, Any]) -> None:
                    nonlocal control_rerun_in_queued, control_upstream_reset_toxic_active, ctrl_cmd_text
                    control_rerun_in_queued = bool(marker.get('queued'))
                    ctrl_cmd_text = str(marker.get('command_id') or '')
                    control_upstream_reset_toxic_active = await asyncio.to_thread(
                        _install_reset_peer_proven,
                        fault_env,
                        toxic_name=ctrl_toxic_name,
                        stream='upstream',
                    )

                try:
                    ctrl_outcome = await _run_gated_client_tx(
                        fault_env,
                        spec,
                        ctl_args=[
                            'rerun-in-tx',
                            driver,
                            ctrl_proxy_url,
                            ctrl_app_name,
                            ctrl_source_id,
                            ctrl_order_key,
                            'false',
                            ctrl_idem_key,
                            run_id,
                            'ctrl_open.json',
                            'ctrl_commit_go',
                        ],
                        run_id=run_id,
                        ready_marker='ctrl_open.json',
                        commit_gate='ctrl_commit_go',
                        on_open=_on_open_ctrl,
                    )
                    control_commit_connection_error = bool(ctrl_outcome.get('commit_connection_error'))
                finally:
                    await asyncio.to_thread(
                        _restore_producer_proxy_checked,
                        fault_env,
                        cleanup_errors,
                        label=f'{row_id} control',
                    )

                control_backend_gone = await asyncio.to_thread(
                    wait_app_backends_gone,
                    spec.direct_db_url,
                    application_name=ctrl_app_name,
                    timeout_s=BACKEND_GONE_TIMEOUT_S,
                )
                control_order_count = await asyncio.to_thread(
                    count_send_in_orders,
                    spec.direct_db_url,
                    order_key=ctrl_order_key,
                )
                if ctrl_cmd_text:
                    ctrl_res = await _client_ctl_json(
                        fault_env,
                        spec,
                        ['command-result', 'l48_rerun', ctrl_cmd_text],
                    )
                    control_command_id_parsed = bool(ctrl_res.get('parsed'))
                    control_command_not_recorded = (
                        control_command_id_parsed and ctrl_res.get('kind') == 'not_recorded'
                    )
                ctrl_after_ids = await _client_list_task_ids(fault_env, spec, 'fault_l48_rerun_source')
                unexpected_new_ids = ctrl_after_ids - ctrl_before_ids - {ctrl_source_id}
                control_unexpected_task_count = len(unexpected_new_ids)
            except _OPERATIONAL_ERRORS as exc:
                post_fault_error = f'{type(exc).__name__}: {exc}'
    except BaseException as exc:
        active_exc = exc
        raise
    finally:
        await asyncio.to_thread(
            _restore_producer_proxy_checked,
            fault_env,
            cleanup_errors,
            label=f'{row_id} finally',
        )
        await _verify_client_backends_gone(
            spec.direct_db_url,
            opened_app_names,
            cleanup_errors,
            label=row_id,
        )
        if active_exc is not None:
            try:
                fault_env.docker.ensure_stopped(spec.worker_service)
            except _OPERATIONAL_ERRORS:
                pass
            _stop_client_helper(fault_env, spec, active_exc=active_exc)

    obs = L48RerunInObservation(
        driver=driver,
        source_failed_with_seed_error=source_failed_with_seed_error,
        rerun_in_queued=rerun_in_queued,
        downstream_reset_toxic_active=downstream_reset_toxic_active,
        commit_connection_error=commit_connection_error,
        backend_gone_after_rst=backend_gone_after_rst,
        command_id_parsed=command_id_parsed,
        pre_retry_order_count=pre_retry_order_count,
        post_rst_rerun_enqueued=post_rst_rerun_enqueued,
        retry_rerun_in_queued=retry_rerun_in_queued,
        retry_committed=retry_committed,
        retry_operational_error=retry_operational_error,
        retry_command_replayed_same_id=retry_command_replayed_same_id,
        final_task_count_delta=final_task_count_delta,
        rerun_task_completed=rerun_task_completed,
        rerun_task_result_exact=rerun_task_result_exact,
        rerun_task_attempts=rerun_task_attempts,
        control_source_failed_with_seed_error=control_source_failed_with_seed_error,
        control_rerun_in_queued=control_rerun_in_queued,
        control_upstream_reset_toxic_active=control_upstream_reset_toxic_active,
        control_commit_connection_error=control_commit_connection_error,
        control_backend_gone=control_backend_gone,
        control_command_id_parsed=control_command_id_parsed,
        control_order_count=control_order_count,
        control_command_not_recorded=control_command_not_recorded,
        control_unexpected_task_count=control_unexpected_task_count,
        setup_failed=setup_error is not None,
        post_fault_error=post_fault_error,
    )
    decision = decide_l48_rerun_in_verdict(obs)

    reason_suffix = f' [reason={decision.reason}]' if decision.reason else ''
    if setup_error is not None:
        summary = f'SETUP_FAILED: {setup_error}{reason_suffix}'
    elif post_fault_error is not None:
        summary = f'INCONCLUSIVE (post-fault harness error): {post_fault_error}{reason_suffix}'
    elif retry_operational_error is not None:
        summary = f'INCONCLUSIVE (retry connection error): {retry_operational_error}{reason_suffix}'
    else:
        summary = (
            f'{spec.display_name} ({driver}): downstream_rst={downstream_reset_toxic_active} '
            f'commit_err={commit_error_class} pre_orders={pre_retry_order_count} '
            f'post_rst_enq={post_rst_rerun_enqueued} retry_replay={retry_command_replayed_same_id} '
            f'task_delta={final_task_count_delta} done={rerun_task_completed} att={rerun_task_attempts}; '
            f'ctrl(orders={control_order_count},not_rec={control_command_not_recorded},'
            f'unexpected_tasks={control_unexpected_task_count}){reason_suffix}'
        )
    if cleanup_errors:
        summary = f'{summary}; cleanup_errors={cleanup_errors}'

    record = RowRecord(
        row=row_id,
        fault=fault_label,
        invariant=invariant_label,
        clients=f'{spec.display_name} ({driver})',
        precondition=precondition_label,
        verdict=decision.verdict,
        calibrated=False,
        summary=summary,
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        doc_limit_ref=decision.doc_limit_ref,
        metrics={
            'client': spec.client.value,
            'driver': driver,
            'verdict_reason': decision.reason,
            'setup_error': setup_error,
            'post_fault_error': post_fault_error,
            'retry_operational_error': retry_operational_error,
            'source_failed_with_seed_error': source_failed_with_seed_error,
            'downstream_reset_toxic_active': downstream_reset_toxic_active,
            'commit_connection_error': commit_connection_error,
            'commit_error_class': commit_error_class,
            'backend_gone_after_rst': backend_gone_after_rst,
            'pre_retry_order_count': pre_retry_order_count,
            'post_rst_rerun_enqueued': post_rst_rerun_enqueued,
            'retry_command_replayed_same_id': retry_command_replayed_same_id,
            'final_task_count_delta': final_task_count_delta,
            'rerun_task_completed': rerun_task_completed,
            'rerun_task_result_exact': rerun_task_result_exact,
            'rerun_task_attempts': rerun_task_attempts,
            'control': {
                'upstream_reset_toxic_active': control_upstream_reset_toxic_active,
                'commit_connection_error': control_commit_connection_error,
                'backend_gone': control_backend_gone,
                'order_count': control_order_count,
                'command_not_recorded': control_command_not_recorded,
                'unexpected_task_count': control_unexpected_task_count,
            },
            'cleanup_errors': cleanup_errors,
        },
    )
    try:
        await _finalize_client_row(
            fault_env,
            spec,
            record=record,
            expected_task_ids=sorted(set(tracked_task_ids)),
        )
    finally:
        _stop_client_helper(fault_env, spec, active_exc=active_exc)
    if cleanup_errors:
        pytest.fail(f'{row_id} cleanup errors beside verdict {record.verdict.value}: {cleanup_errors}')


@pytest.mark.fault_row('L47-rust-sqlx')
@pytest.mark.asyncio(loop_scope='session')
async def test_l47_rust_sqlx(fault_env: FaultEnv) -> None:
    """Fault Row L47-rust-sqlx (``send-in/conn-lost-before-commit``)."""
    await _run_l47_client_driver_row(
        fault_env,
        row_id='L47-rust-sqlx',
        client=L37Client.RUST,
        driver='sqlx',
    )


@pytest.mark.fault_row('L47-rust-tokio-postgres')
@pytest.mark.asyncio(loop_scope='session')
async def test_l47_rust_tokio_postgres(fault_env: FaultEnv) -> None:
    """Fault Row L47-rust-tokio-postgres (``send-in/conn-lost-before-commit``)."""
    await _run_l47_client_driver_row(
        fault_env,
        row_id='L47-rust-tokio-postgres',
        client=L37Client.RUST,
        driver='tokio-postgres',
    )


@pytest.mark.fault_row('L47-ts-pg')
@pytest.mark.asyncio(loop_scope='session')
async def test_l47_ts_pg(fault_env: FaultEnv) -> None:
    """Fault Row L47-ts-pg (``send-in/conn-lost-before-commit``)."""
    await _run_l47_client_driver_row(
        fault_env,
        row_id='L47-ts-pg',
        client=L37Client.TYPESCRIPT,
        driver='pg',
    )


@pytest.mark.fault_row('L47-ts-postgres-js')
@pytest.mark.asyncio(loop_scope='session')
async def test_l47_ts_postgres_js(fault_env: FaultEnv) -> None:
    """Fault Row L47-ts-postgres-js (``send-in/conn-lost-before-commit``)."""
    await _run_l47_client_driver_row(
        fault_env,
        row_id='L47-ts-postgres-js',
        client=L37Client.TYPESCRIPT,
        driver='postgres-js',
    )


@pytest.mark.fault_row('L48-send-in-rust-sqlx')
@pytest.mark.asyncio(loop_scope='session')
async def test_l48_send_in_rust_sqlx(fault_env: FaultEnv) -> None:
    """Fault Row L48-send-in-rust-sqlx (``send-in/lost-commit-reply``)."""
    await _run_l48_send_in_client_driver_row(
        fault_env,
        row_id='L48-send-in-rust-sqlx',
        client=L37Client.RUST,
        driver='sqlx',
    )


@pytest.mark.fault_row('L48-send-in-rust-tokio-postgres')
@pytest.mark.asyncio(loop_scope='session')
async def test_l48_send_in_rust_tokio_postgres(fault_env: FaultEnv) -> None:
    """Fault Row L48-send-in-rust-tokio-postgres (``send-in/lost-commit-reply``)."""
    await _run_l48_send_in_client_driver_row(
        fault_env,
        row_id='L48-send-in-rust-tokio-postgres',
        client=L37Client.RUST,
        driver='tokio-postgres',
    )


@pytest.mark.fault_row('L48-send-in-ts-pg')
@pytest.mark.asyncio(loop_scope='session')
async def test_l48_send_in_ts_pg(fault_env: FaultEnv) -> None:
    """Fault Row L48-send-in-ts-pg (``send-in/lost-commit-reply``)."""
    await _run_l48_send_in_client_driver_row(
        fault_env,
        row_id='L48-send-in-ts-pg',
        client=L37Client.TYPESCRIPT,
        driver='pg',
    )


@pytest.mark.fault_row('L48-send-in-ts-postgres-js')
@pytest.mark.asyncio(loop_scope='session')
async def test_l48_send_in_ts_postgres_js(fault_env: FaultEnv) -> None:
    """Fault Row L48-send-in-ts-postgres-js (``send-in/lost-commit-reply``)."""
    await _run_l48_send_in_client_driver_row(
        fault_env,
        row_id='L48-send-in-ts-postgres-js',
        client=L37Client.TYPESCRIPT,
        driver='postgres-js',
    )


@pytest.mark.fault_row('L48-rerun-in-rust-sqlx')
@pytest.mark.asyncio(loop_scope='session')
async def test_l48_rerun_in_rust_sqlx(fault_env: FaultEnv) -> None:
    """Fault Row L48-rerun-in-rust-sqlx (``rerun-in-caller-tx/lost-commit-reply``)."""
    await _run_l48_rerun_in_client_driver_row(
        fault_env,
        row_id='L48-rerun-in-rust-sqlx',
        client=L37Client.RUST,
        driver='sqlx',
    )


@pytest.mark.fault_row('L48-rerun-in-rust-tokio-postgres')
@pytest.mark.asyncio(loop_scope='session')
async def test_l48_rerun_in_rust_tokio_postgres(fault_env: FaultEnv) -> None:
    """Fault Row L48-rerun-in-rust-tokio-postgres (``rerun-in-caller-tx/lost-commit-reply``)."""
    await _run_l48_rerun_in_client_driver_row(
        fault_env,
        row_id='L48-rerun-in-rust-tokio-postgres',
        client=L37Client.RUST,
        driver='tokio-postgres',
    )


@pytest.mark.fault_row('L48-rerun-in-ts-pg')
@pytest.mark.asyncio(loop_scope='session')
async def test_l48_rerun_in_ts_pg(fault_env: FaultEnv) -> None:
    """Fault Row L48-rerun-in-ts-pg (``rerun-in-caller-tx/lost-commit-reply``)."""
    await _run_l48_rerun_in_client_driver_row(
        fault_env,
        row_id='L48-rerun-in-ts-pg',
        client=L37Client.TYPESCRIPT,
        driver='pg',
    )


@pytest.mark.fault_row('L48-rerun-in-ts-postgres-js')
@pytest.mark.asyncio(loop_scope='session')
async def test_l48_rerun_in_ts_postgres_js(fault_env: FaultEnv) -> None:
    """Fault Row L48-rerun-in-ts-postgres-js (``rerun-in-caller-tx/lost-commit-reply``)."""
    await _run_l48_rerun_in_client_driver_row(
        fault_env,
        row_id='L48-rerun-in-ts-postgres-js',
        client=L37Client.TYPESCRIPT,
        driver='postgres-js',
    )
