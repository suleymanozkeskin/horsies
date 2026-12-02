"""Fault Rows L47 and L48: transactional ``send_in`` and ``rerun_task_in`` under connection faults.

- ``L47`` (``send-in/conn-lost-before-commit``): Caller writes an application row
  (``fault_send_in_orders``) and calls ``send_in_async`` inside one caller transaction
  routed through Toxiproxy ``producer-pg``, verifies ``CommandNotRecorded`` while the
  transaction is open, then drops ``producer-pg`` before ``COMMIT`` across both
  ``psycopg.AsyncConnection`` and SQLAlchemy ``AsyncConnection`` (``postgresql+psycopg``).
  Proves both the app row and the task vanish together (``0`` orders, ``CommandNotRecorded``,
  ``0`` tasks), then retrying the whole business transaction with the same key commits
  both atomically, executes once, and replays cleanly under INV-6.
- ``L48-send-in`` (``send-in/lost-commit-reply``): Caller inserts into
  ``fault_send_in_orders`` and calls ``send_in_async`` with an ``idempotency_key``, then
  injects Toxiproxy ``downstream`` ``reset_peer`` on ``producer-pg`` before ``COMMIT`` so
  PostgreSQL commits durably while the caller's ``commit()`` fails across both async
  drivers. Proves ``parse_command_id`` + ``command_result_async`` recovers
  ``CommandApplied(TaskEnqueued)`` before any retry, retrying the whole transaction with
  the same key returns ``CommandApplied(TaskKeyReplayed)`` with zero duplicate tasks, and
  an uncommitted control reports ``CommandNotRecorded``.
- ``L48-rerun-in`` (``rerun-in-caller-tx/lost-commit-reply``): Seeds a real failed source
  task via the live worker with enqueue-time ``retain_rerun_input_default=True``, calls
  ``rerun_task_in_async`` inside a caller transaction with ``fault_send_in_orders``, and
  injects ``downstream`` ``reset_peer`` on ``COMMIT`` across both async drivers. Proves
  ``parse_rerun_command_id`` + ``command_result_async`` recovers
  ``CommandApplied(RerunEnqueued)``, retrying the caller transaction replays
  ``CommandApplied(RerunKeyReplayed)`` with the first rerun task id (exact 2 tasks total:
  source + rerun), the worker executes the rerun to ``COMPLETED``, and an uncommitted
  control reports ``CommandNotRecorded``.
"""

from __future__ import annotations

import asyncio
import time
import urllib.parse
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import timedelta
from typing import Any, Final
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
from faults.tier1.harness.verdicts import (
    L47DriverObservation,
    L47Observation,
    L48RerunInDriverObservation,
    L48RerunInObservation,
    L48SendInDriverObservation,
    L48SendInObservation,
    decide_l47_verdict,
    decide_l48_rerun_in_verdict,
    decide_l48_send_in_verdict,
)
from faults.tier1.tests.conftest import FaultEnv

APP_DB_NAME: Final = 'core'
DRIVERS: Final[tuple[str, ...]] = ('psycopg', 'sqlalchemy')
TASK_TERMINAL_TIMEOUT_S: Final = 30.0
BACKEND_GONE_TIMEOUT_S: Final = 10.0
RESET_TOXICITY: Final = 1.0
RERUN_RETENTION_DAYS: Final = 30
RERUN_RESERVATION_HOURS: Final = 24
RERUN_SEED_ERROR_CODE: Final = 'L48_SEED_FAILURE'
CALLER_TX_ERRORS: Final[tuple[type[BaseException], ...]] = (
    psycopg.Error,
    SQLAlchemyError,
    OSError,
)
_OPERATIONAL_ERRORS: Final[tuple[type[BaseException], ...]] = (
    MonitoringReadError,
    psycopg.Error,
    SQLAlchemyError,
    OSError,
    TimeoutError,
    RuntimeError,
)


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


@asynccontextmanager
async def _open_caller_tx(
    driver: str,
    *,
    proxy_db_url: str,
    application_name: str,
) -> AsyncIterator[psycopg.AsyncConnection[Any] | AsyncConnection]:
    """Open a fresh 1-connection transaction over ``proxy_db_url`` for ``driver``."""
    conn_url = _with_application_name(proxy_db_url, application_name)
    if driver == 'psycopg':
        async with await psycopg.AsyncConnection.connect(conn_url) as conn:
            async with conn.transaction():
                yield conn
        return
    if driver == 'sqlalchemy':
        engine = create_async_engine(_to_sqlalchemy_psycopg_url(conn_url), poolclass=NullPool)
        try:
            async with engine.connect() as conn:
                async with conn.begin():
                    yield conn
        finally:
            await engine.dispose()
        return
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


def _disable_producer_proxy_proven(fault_env: FaultEnv) -> bool:
    fault_env.toxiproxy.set_enabled('producer-pg', False)
    proxy = fault_env.toxiproxy.get_proxy('producer-pg')
    return not bool(proxy.get('enabled', True))


def _install_downstream_reset_proven(fault_env: FaultEnv, *, toxic_name: str) -> bool:
    fault_env.toxiproxy.add_reset_peer(
        'producer-pg',
        timeout_ms=0,
        stream='downstream',
        name=toxic_name,
        toxicity=RESET_TOXICITY,
    )
    proxy = fault_env.toxiproxy.get_proxy('producer-pg')
    return any(
        t.get('name') == toxic_name
        and t.get('type') == 'reset_peer'
        and t.get('stream') == 'downstream'
        for t in proxy.get('toxics', [])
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
    schema = await caller_app.get_broker().ensure_schema_initialized()
    assert is_ok(schema), f'Failed to initialize caller app broker handle: {schema!r}'
    return caller_app


# ---------------------------------------------------------------------------
# L47: send-in/conn-lost-before-commit
# ---------------------------------------------------------------------------


@pytest.mark.fault_row('L47')
@pytest.mark.asyncio(loop_scope='session')
async def test_l47_send_in_conn_lost_before_commit(fault_env: FaultEnv) -> None:
    """Fault Row L47 (``send-in/conn-lost-before-commit``) across psycopg & SQLAlchemy."""
    started = time.monotonic()
    run_id = fault_env.new_run_id('l47')
    tracked_task_ids: list[str] = []
    cleanup_errors: list[str] = []
    driver_observations: list[L47DriverObservation] = []
    setup_error: str | None = None
    post_fault_error: str | None = None
    caller_app: Horsies | None = None

    try:
        try:
            await fault_env.start_worker_ready()
            caller_app = await _build_send_in_app(fault_env, retain_rerun_input_default=False)

            @caller_app.task(name='fault_l47_send_in_echo')
            def l47_task(*, label: str) -> Result[str, TaskError]:
                return Ok(f'l47_ok:{label}')
        except AssertionError:
            raise
        except _OPERATIONAL_ERRORS as exc:
            setup_error = f'{type(exc).__name__}: {exc}'

        if setup_error is None:
            assert caller_app is not None
            try:
                for driver in DRIVERS:
                    order_key = f'l47_{driver}_{run_id}'
                    idem_key = f'l47_key_{driver}_{run_id}'
                    label = f'l47_{driver}_{run_id}'
                    expected_value = f'l47_ok:{label}'
                    app_name = f'fault_l47_{driver}_{run_id[-8:]}'
                    before_ids = set(
                        await list_task_ids_by_name(instance.app, task_name='fault_l47_send_in_echo'),
                    )

                    send_in_queued = False
                    open_tx_command_not_recorded = False
                    open_tx_order_count = -1
                    proxy_disabled_proven = False
                    commit_raised = False
                    cmd_text = ''

                    try:
                        async with _open_caller_tx(
                            driver,
                            proxy_db_url=fault_env.producer_proxy_db_url,
                            application_name=app_name,
                        ) as conn:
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

                            proxy_disabled_proven = await asyncio.to_thread(
                                _disable_producer_proxy_proven,
                                fault_env,
                            )
                            fault_env.mark_fault_injected(
                                f'L47 {driver} producer-pg disabled before COMMIT',
                            )
                    except CALLER_TX_ERRORS:
                        commit_raised = True
                    finally:
                        await asyncio.to_thread(
                            _restore_producer_proxy_checked,
                            fault_env,
                            cleanup_errors,
                            label=f'L47/{driver} after drop',
                        )

                    backend_gone = await asyncio.to_thread(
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
                    post_drop_command_not_recorded = False
                    if parsed_res is not None and is_ok(parsed_res):
                        after_drop_res = await caller_app.command_result_async(parsed_res.ok_value)
                        post_drop_command_not_recorded = after_drop_res == Ok(CommandNotRecorded())
                    after_drop_ids = set(
                        await list_task_ids_by_name(instance.app, task_name='fault_l47_send_in_echo'),
                    )
                    post_drop_task_count = len(after_drop_ids - before_ids)

                    # Retry the entire business transaction with the exact same order_key and idem_key.
                    retry_send_in_queued = False
                    retry_committed = False
                    retry_cmd_text = ''
                    retry_app_name = f'fault_l47_retry_{driver}_{run_id[-8:]}'
                    try:
                        async with _open_caller_tx(
                            driver,
                            proxy_db_url=fault_env.producer_proxy_db_url,
                            application_name=retry_app_name,
                        ) as conn:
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
                        retry_committed = True
                    except CALLER_TX_ERRORS:
                        retry_committed = False

                    retry_order_count = await asyncio.to_thread(
                        count_send_in_orders,
                        fault_env.direct_db_url,
                        order_key=order_key,
                    )
                    retry_command_enqueued = False
                    retry_task_completed = False
                    retry_task_result_exact = False
                    retry_task_attempts = 0
                    replay_returned_same_id = False
                    enqueued_handle = None

                    if retry_cmd_text:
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

                        # Prove idempotency replay in a fresh caller tx returns the same task id.
                        replay_cmd_text = ''
                        async with _open_caller_tx(
                            driver,
                            proxy_db_url=fault_env.producer_proxy_db_url,
                            application_name=f'fault_l47_replay_{driver}_{run_id[-8:]}',
                        ) as conn:
                            replay_q = await l47_task.with_options(
                                idempotency_key=idem_key,
                            ).send_in_async(
                                AppTransaction(conn, database=APP_DB_NAME),
                                label=label,
                            )
                            if is_ok(replay_q) and isinstance(replay_q.ok_value, Queued):
                                replay_cmd_text = str(replay_q.ok_value.command_id)
                        if replay_cmd_text:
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
                            assert is_ok(replayed), f'INV-6 replay probe failed for {_key}: {replayed!r}'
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

                    driver_observations.append(
                        L47DriverObservation(
                            driver=driver,
                            send_in_queued=send_in_queued,
                            open_tx_command_not_recorded=open_tx_command_not_recorded,
                            open_tx_order_count=open_tx_order_count,
                            proxy_disabled_proven=proxy_disabled_proven,
                            commit_raised=commit_raised,
                            backend_gone_after_drop=backend_gone,
                            command_id_parsed=command_id_parsed,
                            post_drop_order_count=post_drop_order_count,
                            post_drop_command_not_recorded=post_drop_command_not_recorded,
                            post_drop_task_count=post_drop_task_count,
                            retry_send_in_queued=retry_send_in_queued,
                            retry_committed=retry_committed,
                            retry_order_count=retry_order_count,
                            retry_command_enqueued=retry_command_enqueued,
                            retry_task_count=retry_task_count,
                            retry_task_completed=retry_task_completed,
                            retry_task_result_exact=retry_task_result_exact,
                            retry_task_attempts=retry_task_attempts,
                            replay_returned_same_id=replay_returned_same_id,
                        ),
                    )
            except _OPERATIONAL_ERRORS as exc:
                post_fault_error = f'{type(exc).__name__}: {exc}'
    finally:
        await asyncio.to_thread(
            _restore_producer_proxy_checked,
            fault_env,
            cleanup_errors,
            label='L47 finally',
        )
        if caller_app is not None:
            try:
                await caller_app.get_broker().close_async()
            except _OPERATIONAL_ERRORS as exc:
                cleanup_errors.append(f'L47 close caller_app: {type(exc).__name__}: {exc}')

    obs = L47Observation(
        drivers=tuple(driver_observations),
        setup_failed=setup_error is not None,
        post_fault_error=post_fault_error,
    )
    decision = decide_l47_verdict(obs)

    if setup_error is not None:
        summary = f'SETUP_FAILED: {setup_error}'
    elif post_fault_error is not None:
        summary = f'INCONCLUSIVE (post-fault harness error): {post_fault_error}'
    else:
        summary = '; '.join(
            (
                f'{d.driver}: drop(orders={d.post_drop_order_count},'
                f'not_rec={d.post_drop_command_not_recorded},tasks={d.post_drop_task_count}) -> '
                f'retry(orders={d.retry_order_count},enq={d.retry_command_enqueued},'
                f'tasks={d.retry_task_count},done={d.retry_task_completed},'
                f'att={d.retry_task_attempts},replay={d.replay_returned_same_id})'
            )
            for d in driver_observations
        )
    if cleanup_errors:
        summary = f'{summary}; cleanup_errors={cleanup_errors}'

    record = RowRecord(
        row='L47',
        fault='Connection dropped (producer-pg disabled) after send_in_async before COMMIT (psycopg + SQLAlchemy)',
        invariant='Neither app row nor task survives uncommitted drop; CommandNotRecorded returned; retry commits both atomically and runs once',
        clients='Python',
        precondition='Caller writes app row + send_in_async in one caller transaction over producer-pg',
        verdict=decision.verdict,
        calibrated=False,
        summary=summary,
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        doc_limit_ref=decision.doc_limit_ref,
        metrics={
            'setup_error': setup_error,
            'post_fault_error': post_fault_error,
            'drivers': [
                {
                    'driver': d.driver,
                    'send_in_queued': d.send_in_queued,
                    'open_tx_command_not_recorded': d.open_tx_command_not_recorded,
                    'open_tx_order_count': d.open_tx_order_count,
                    'proxy_disabled_proven': d.proxy_disabled_proven,
                    'commit_raised': d.commit_raised,
                    'backend_gone_after_drop': d.backend_gone_after_drop,
                    'command_id_parsed': d.command_id_parsed,
                    'post_drop_order_count': d.post_drop_order_count,
                    'post_drop_command_not_recorded': d.post_drop_command_not_recorded,
                    'post_drop_task_count': d.post_drop_task_count,
                    'retry_order_count': d.retry_order_count,
                    'retry_command_enqueued': d.retry_command_enqueued,
                    'retry_task_count': d.retry_task_count,
                    'retry_task_completed': d.retry_task_completed,
                    'retry_task_result_exact': d.retry_task_result_exact,
                    'retry_task_attempts': d.retry_task_attempts,
                    'replay_returned_same_id': d.replay_returned_same_id,
                }
                for d in driver_observations
            ],
            'cleanup_errors': cleanup_errors,
        },
    )
    await fault_env.verify_and_record(
        record,
        expected_task_ids=sorted(set(tracked_task_ids)),
        final_exit_expectation=ExitExpectation.CLEAN_STOP,
    )
    if cleanup_errors:
        pytest.fail(f'L47 cleanup errors beside verdict {record.verdict.value}: {cleanup_errors}')


# ---------------------------------------------------------------------------
# L48-send-in: send-in/lost-commit-reply
# ---------------------------------------------------------------------------


@pytest.mark.fault_row('L48-send-in')
@pytest.mark.asyncio(loop_scope='session')
async def test_l48_send_in_lost_commit_reply(fault_env: FaultEnv) -> None:
    """Fault Row L48-send-in (``send-in/lost-commit-reply``) across psycopg & SQLAlchemy."""
    started = time.monotonic()
    run_id = fault_env.new_run_id('l48s')
    tracked_task_ids: list[str] = []
    cleanup_errors: list[str] = []
    driver_observations: list[L48SendInDriverObservation] = []
    setup_error: str | None = None
    post_fault_error: str | None = None
    caller_app: Horsies | None = None

    control_send_in_queued = False
    control_proxy_disabled_proven = False
    control_commit_raised = False
    control_backend_gone = False
    control_command_id_parsed = False
    control_order_count = -1
    control_command_not_recorded = False
    control_task_count = -1

    try:
        try:
            await fault_env.start_worker_ready()
            caller_app = await _build_send_in_app(fault_env, retain_rerun_input_default=False)

            @caller_app.task(name='fault_l48_send_in_echo')
            def l48_send_task(*, label: str) -> Result[str, TaskError]:
                return Ok(f'l48_send_in_ok:{label}')
        except AssertionError:
            raise
        except _OPERATIONAL_ERRORS as exc:
            setup_error = f'{type(exc).__name__}: {exc}'

        if setup_error is None:
            assert caller_app is not None
            try:
                for driver in DRIVERS:
                    order_key = f'l48s_{driver}_{run_id}'
                    idem_key = f'l48s_key_{driver}_{run_id}'
                    label = f'l48s_{driver}_{run_id}'
                    expected_value = f'l48_send_in_ok:{label}'
                    app_name = f'fault_l48s_{driver}_{run_id[-8:]}'
                    toxic_name = f'l48s_rst_{driver}'
                    before_ids = set(
                        await list_task_ids_by_name(instance.app, task_name='fault_l48_send_in_echo'),
                    )

                    send_in_queued = False
                    downstream_reset_toxic_active = False
                    commit_raised = False
                    cmd_text = ''

                    try:
                        async with _open_caller_tx(
                            driver,
                            proxy_db_url=fault_env.producer_proxy_db_url,
                            application_name=app_name,
                        ) as conn:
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

                            downstream_reset_toxic_active = await asyncio.to_thread(
                                _install_downstream_reset_proven,
                                fault_env,
                                toxic_name=toxic_name,
                            )
                            fault_env.mark_fault_injected(
                                f'L48-send-in {driver} downstream reset_peer on COMMIT',
                            )
                    except CALLER_TX_ERRORS:
                        commit_raised = True
                    finally:
                        await asyncio.to_thread(
                            _restore_producer_proxy_checked,
                            fault_env,
                            cleanup_errors,
                            label=f'L48-send-in/{driver} after downstream RST',
                        )

                    await asyncio.to_thread(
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

                    post_rst_command_enqueued = False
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

                    # Retry the whole caller transaction with the same idempotency key.
                    retry_send_in_queued = False
                    retry_committed = False
                    retry_cmd_text = ''
                    try:
                        async with _open_caller_tx(
                            driver,
                            proxy_db_url=fault_env.producer_proxy_db_url,
                            application_name=f'fault_l48s_retry_{driver}_{run_id[-8:]}',
                        ) as conn:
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
                        retry_committed = True
                    except CALLER_TX_ERRORS:
                        retry_committed = False

                    retry_command_replayed_same_id = False
                    if retry_cmd_text and first_handle is not None:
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

                    task_completed = False
                    task_result_exact = False
                    task_attempts = 0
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
                            assert is_ok(replayed), f'INV-6 replay probe failed for {_key}: {replayed!r}'
                            return str(replayed.ok_value.task_id)

                        fault_env.register_keyed_send(
                            idem_key,
                            [str(first_handle.task_id)],
                            replay_probe=_make_replay_probe,
                        )

                    final_order_count = await asyncio.to_thread(
                        count_send_in_orders,
                        fault_env.direct_db_url,
                        order_key=order_key,
                    )
                    after_ids = set(
                        await list_task_ids_by_name(instance.app, task_name='fault_l48_send_in_echo'),
                    )
                    final_task_count = len(after_ids - before_ids)
                    tracked_task_ids.extend(sorted(after_ids - before_ids))

                    driver_observations.append(
                        L48SendInDriverObservation(
                            driver=driver,
                            send_in_queued=send_in_queued,
                            downstream_reset_toxic_active=downstream_reset_toxic_active,
                            commit_raised=commit_raised,
                            command_id_parsed=command_id_parsed,
                            pre_retry_order_count=pre_retry_order_count,
                            post_rst_command_enqueued=post_rst_command_enqueued,
                            retry_send_in_queued=retry_send_in_queued,
                            retry_committed=retry_committed,
                            retry_command_replayed_same_id=retry_command_replayed_same_id,
                            final_order_count=final_order_count,
                            final_task_count=final_task_count,
                            task_completed=task_completed,
                            task_result_exact=task_result_exact,
                            task_attempts=task_attempts,
                        ),
                    )

                # Uncommitted control: drop producer-pg before COMMIT -> CommandNotRecorded + 0 orders.
                ctrl_order_key = f'l48s_ctrl_{run_id}'
                ctrl_idem_key = f'l48s_ctrl_key_{run_id}'
                ctrl_app_name = f'fault_l48s_ctrl_{run_id[-8:]}'
                ctrl_before_ids = set(
                    await list_task_ids_by_name(instance.app, task_name='fault_l48_send_in_echo'),
                )
                ctrl_cmd_text = ''
                try:
                    async with _open_caller_tx(
                        'psycopg',
                        proxy_db_url=fault_env.producer_proxy_db_url,
                        application_name=ctrl_app_name,
                    ) as conn:
                        await _insert_order_row(conn, order_key=ctrl_order_key)
                        ctrl_q = await l48_send_task.with_options(
                            idempotency_key=ctrl_idem_key,
                        ).send_in_async(
                            AppTransaction(conn, database=APP_DB_NAME),
                            label=f'ctrl_{run_id}',
                        )
                        if is_ok(ctrl_q) and isinstance(ctrl_q.ok_value, Queued):
                            control_send_in_queued = True
                            ctrl_cmd_text = str(ctrl_q.ok_value.command_id)
                        control_proxy_disabled_proven = await asyncio.to_thread(
                            _disable_producer_proxy_proven,
                            fault_env,
                        )
                except CALLER_TX_ERRORS:
                    control_commit_raised = True
                finally:
                    await asyncio.to_thread(
                        _restore_producer_proxy_checked,
                        fault_env,
                        cleanup_errors,
                        label='L48-send-in control',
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
            label='L48-send-in finally',
        )
        if caller_app is not None:
            try:
                await caller_app.get_broker().close_async()
            except _OPERATIONAL_ERRORS as exc:
                cleanup_errors.append(f'L48-send-in close caller_app: {type(exc).__name__}: {exc}')

    obs = L48SendInObservation(
        drivers=tuple(driver_observations),
        control_send_in_queued=control_send_in_queued,
        control_proxy_disabled_proven=control_proxy_disabled_proven,
        control_commit_raised=control_commit_raised,
        control_backend_gone=control_backend_gone,
        control_command_id_parsed=control_command_id_parsed,
        control_order_count=control_order_count,
        control_command_not_recorded=control_command_not_recorded,
        control_task_count=control_task_count,
        setup_failed=setup_error is not None,
        post_fault_error=post_fault_error,
    )
    decision = decide_l48_send_in_verdict(obs)

    if setup_error is not None:
        summary = f'SETUP_FAILED: {setup_error}'
    elif post_fault_error is not None:
        summary = f'INCONCLUSIVE (post-fault harness error): {post_fault_error}'
    else:
        parts = [
            (
                f'{d.driver}: pre_orders={d.pre_retry_order_count},'
                f'post_rst_enq={d.post_rst_command_enqueued},'
                f'retry_replay={d.retry_command_replayed_same_id},'
                f'tasks={d.final_task_count},done={d.task_completed},att={d.task_attempts}'
            )
            for d in driver_observations
        ]
        summary = (
            f'{"; ".join(parts)}; '
            f'ctrl(orders={control_order_count},not_rec={control_command_not_recorded},'
            f'tasks={control_task_count})'
        )
    if cleanup_errors:
        summary = f'{summary}; cleanup_errors={cleanup_errors}'

    record = RowRecord(
        row='L48-send-in',
        fault='Downstream reset_peer on COMMIT after send_in_async (psycopg + SQLAlchemy) + uncommitted control',
        invariant='command_result_async(parse_command_id) recovers TaskEnqueued after lost COMMIT reply; retry replays same task id with 0 duplicates; uncommitted control returns CommandNotRecorded',
        clients='Python',
        precondition='Caller persists str(command_id) and uses idempotency_key in caller transaction',
        verdict=decision.verdict,
        calibrated=False,
        summary=summary,
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        doc_limit_ref=decision.doc_limit_ref,
        metrics={
            'setup_error': setup_error,
            'post_fault_error': post_fault_error,
            'drivers': [
                {
                    'driver': d.driver,
                    'downstream_reset_toxic_active': d.downstream_reset_toxic_active,
                    'commit_raised': d.commit_raised,
                    'pre_retry_order_count': d.pre_retry_order_count,
                    'post_rst_command_enqueued': d.post_rst_command_enqueued,
                    'retry_command_replayed_same_id': d.retry_command_replayed_same_id,
                    'final_order_count': d.final_order_count,
                    'final_task_count': d.final_task_count,
                    'task_completed': d.task_completed,
                    'task_result_exact': d.task_result_exact,
                    'task_attempts': d.task_attempts,
                }
                for d in driver_observations
            ],
            'control': {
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
        pytest.fail(
            f'L48-send-in cleanup errors beside verdict {record.verdict.value}: {cleanup_errors}',
        )


# ---------------------------------------------------------------------------
# L48-rerun-in: rerun-in-caller-tx/lost-commit-reply
# ---------------------------------------------------------------------------


@pytest.mark.fault_row('L48-rerun-in')
@pytest.mark.asyncio(loop_scope='session')
async def test_l48_rerun_in_lost_commit_reply(fault_env: FaultEnv) -> None:
    """Fault Row L48-rerun-in (``rerun-in-caller-tx/lost-commit-reply``) across psycopg & SQLAlchemy."""
    started = time.monotonic()
    run_id = fault_env.new_run_id('l48r')
    tracked_task_ids: list[str] = []
    cleanup_errors: list[str] = []
    driver_observations: list[L48RerunInDriverObservation] = []
    setup_error: str | None = None
    post_fault_error: str | None = None
    caller_app: Horsies | None = None

    control_source_failed = False
    control_rerun_in_queued = False
    control_proxy_disabled_proven = False
    control_commit_raised = False
    control_backend_gone = False
    control_command_id_parsed = False
    control_order_count = -1
    control_command_not_recorded = False
    control_rerun_task_created = True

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
        except AssertionError:
            raise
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
                assert is_ok(sent), f'Failed to enqueue L48 rerun source {case_id}: {sent!r}'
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
                for driver in DRIVERS:
                    case_id = f'l48r_{driver}'
                    label = f'l48r_{driver}_{run_id}'
                    order_key = f'l48r_ord_{driver}_{run_id}'
                    idem_key = f'l48r_key_{driver}_{run_id}'
                    app_name = f'fault_l48r_{driver}_{run_id[-8:]}'
                    toxic_name = f'l48r_rst_{driver}'
                    expected_rerun_value = f'l48_rerun_ok:{label}'

                    before_ids = set(
                        await list_task_ids_by_name(instance.app, task_name='fault_l48_rerun_source'),
                    )
                    source_task_id, source_failed_ok = await _seed_failed_source(
                        case_id=case_id,
                        label=label,
                    )
                    rerun_cmd = RerunCommand(
                        source_task_id=source_task_id,
                        good_until=None,
                        idempotency_key=idem_key,
                    )

                    rerun_in_queued = False
                    downstream_reset_toxic_active = False
                    commit_raised = False
                    cmd_text = ''

                    try:
                        async with _open_caller_tx(
                            driver,
                            proxy_db_url=fault_env.producer_proxy_db_url,
                            application_name=app_name,
                        ) as conn:
                            await _insert_order_row(conn, order_key=order_key)
                            queued_res = await caller_app.rerun_task_in_async(
                                AppTransaction(conn, database=APP_DB_NAME),
                                rerun_cmd,
                                rerun_policy,
                            )
                            if is_ok(queued_res) and isinstance(queued_res.ok_value, Queued):
                                rerun_in_queued = True
                                cmd_text = str(queued_res.ok_value.command_id)

                            downstream_reset_toxic_active = await asyncio.to_thread(
                                _install_downstream_reset_proven,
                                fault_env,
                                toxic_name=toxic_name,
                            )
                            fault_env.mark_fault_injected(
                                f'L48-rerun-in {driver} downstream reset_peer on COMMIT',
                            )
                    except CALLER_TX_ERRORS:
                        commit_raised = True
                    finally:
                        await asyncio.to_thread(
                            _restore_producer_proxy_checked,
                            fault_env,
                            cleanup_errors,
                            label=f'L48-rerun-in/{driver} after downstream RST',
                        )

                    await asyncio.to_thread(
                        wait_app_backends_gone,
                        fault_env.direct_db_url,
                        application_name=app_name,
                        timeout_s=BACKEND_GONE_TIMEOUT_S,
                    )

                    parsed_res = (
                        caller_app.parse_rerun_command_id(cmd_text) if cmd_text else None
                    )
                    command_id_parsed = parsed_res is not None and is_ok(parsed_res)
                    pre_retry_order_count = await asyncio.to_thread(
                        count_send_in_orders,
                        fault_env.direct_db_url,
                        order_key=order_key,
                    )

                    post_rst_rerun_enqueued = False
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

                    # Retry the whole caller transaction with the same idempotency_key.
                    retry_rerun_in_queued = False
                    retry_committed = False
                    retry_cmd_text = ''
                    try:
                        async with _open_caller_tx(
                            driver,
                            proxy_db_url=fault_env.producer_proxy_db_url,
                            application_name=f'fault_l48r_retry_{driver}_{run_id[-8:]}',
                        ) as conn:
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
                        retry_committed = True
                    except CALLER_TX_ERRORS:
                        retry_committed = False

                    retry_command_replayed_same_id = False
                    if retry_cmd_text and first_rerun_task_id is not None:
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

                    rerun_task_completed = False
                    rerun_task_result_exact = False
                    rerun_task_attempts = 0
                    if first_rerun_task_id is not None:
                        tracked_task_ids.append(str(first_rerun_task_id))
                        rerun_detail = await wait_task_detail(
                            instance.app,
                            first_rerun_task_id,
                            timeout_s=TASK_TERMINAL_TIMEOUT_S,
                        )
                        rerun_read = await instance.app.get_result_async(
                            first_rerun_task_id,
                            wait_ms=5_000,
                        )
                        rerun_task_completed = rerun_detail.task_row.status == 'COMPLETED'
                        rerun_task_result_exact = (
                            is_ok(rerun_read)
                            and isinstance(rerun_read.ok_value, Succeeded)
                            and rerun_read.ok_value.value == expected_rerun_value
                        )
                        rerun_task_attempts = len(rerun_detail.attempts)

                    final_order_count = await asyncio.to_thread(
                        count_send_in_orders,
                        fault_env.direct_db_url,
                        order_key=order_key,
                    )
                    after_ids = set(
                        await list_task_ids_by_name(instance.app, task_name='fault_l48_rerun_source'),
                    )
                    final_task_count_delta = len(after_ids - before_ids)
                    tracked_task_ids.extend(sorted(after_ids - before_ids))

                    driver_observations.append(
                        L48RerunInDriverObservation(
                            driver=driver,
                            source_failed_with_retained_input=source_failed_ok,
                            rerun_in_queued=rerun_in_queued,
                            downstream_reset_toxic_active=downstream_reset_toxic_active,
                            commit_raised=commit_raised,
                            command_id_parsed=command_id_parsed,
                            pre_retry_order_count=pre_retry_order_count,
                            post_rst_rerun_enqueued=post_rst_rerun_enqueued,
                            retry_rerun_in_queued=retry_rerun_in_queued,
                            retry_committed=retry_committed,
                            retry_command_replayed_same_id=retry_command_replayed_same_id,
                            final_order_count=final_order_count,
                            final_task_count_delta=final_task_count_delta,
                            rerun_task_completed=rerun_task_completed,
                            rerun_task_result_exact=rerun_task_result_exact,
                            rerun_task_attempts=rerun_task_attempts,
                        ),
                    )

                # Uncommitted control: drop producer-pg before COMMIT -> CommandNotRecorded, no rerun row.
                ctrl_before_ids = set(
                    await list_task_ids_by_name(instance.app, task_name='fault_l48_rerun_source'),
                )
                ctrl_source_id, control_source_failed = await _seed_failed_source(
                    case_id='l48r_ctrl',
                    label=f'ctrl_{run_id}',
                )
                ctrl_order_key = f'l48r_ctrl_ord_{run_id}'
                ctrl_app_name = f'fault_l48r_ctrl_{run_id[-8:]}'
                ctrl_cmd_text = ''
                try:
                    async with _open_caller_tx(
                        'psycopg',
                        proxy_db_url=fault_env.producer_proxy_db_url,
                        application_name=ctrl_app_name,
                    ) as conn:
                        await _insert_order_row(conn, order_key=ctrl_order_key)
                        ctrl_q = await caller_app.rerun_task_in_async(
                            AppTransaction(conn, database=APP_DB_NAME),
                            RerunCommand(
                                source_task_id=ctrl_source_id,
                                good_until=None,
                                idempotency_key=f'l48r_ctrl_key_{run_id}',
                            ),
                            rerun_policy,
                        )
                        if is_ok(ctrl_q) and isinstance(ctrl_q.ok_value, Queued):
                            control_rerun_in_queued = True
                            ctrl_cmd_text = str(ctrl_q.ok_value.command_id)
                        control_proxy_disabled_proven = await asyncio.to_thread(
                            _disable_producer_proxy_proven,
                            fault_env,
                        )
                except CALLER_TX_ERRORS:
                    control_commit_raised = True
                finally:
                    await asyncio.to_thread(
                        _restore_producer_proxy_checked,
                        fault_env,
                        cleanup_errors,
                        label='L48-rerun-in control',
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
                # Only ctrl_source_id should exist in ctrl_after_ids - ctrl_before_ids.
                control_rerun_task_created = len(ctrl_after_ids - ctrl_before_ids) != 1
            except _OPERATIONAL_ERRORS as exc:
                post_fault_error = f'{type(exc).__name__}: {exc}'
    finally:
        await asyncio.to_thread(
            _restore_producer_proxy_checked,
            fault_env,
            cleanup_errors,
            label='L48-rerun-in finally',
        )
        if caller_app is not None:
            try:
                await caller_app.get_broker().close_async()
            except _OPERATIONAL_ERRORS as exc:
                cleanup_errors.append(
                    f'L48-rerun-in close caller_app: {type(exc).__name__}: {exc}',
                )

    obs = L48RerunInObservation(
        drivers=tuple(driver_observations),
        control_source_failed=control_source_failed,
        control_rerun_in_queued=control_rerun_in_queued,
        control_proxy_disabled_proven=control_proxy_disabled_proven,
        control_commit_raised=control_commit_raised,
        control_backend_gone=control_backend_gone,
        control_command_id_parsed=control_command_id_parsed,
        control_order_count=control_order_count,
        control_command_not_recorded=control_command_not_recorded,
        control_rerun_task_created=control_rerun_task_created,
        setup_failed=setup_error is not None,
        post_fault_error=post_fault_error,
    )
    decision = decide_l48_rerun_in_verdict(obs)

    if setup_error is not None:
        summary = f'SETUP_FAILED: {setup_error}'
    elif post_fault_error is not None:
        summary = f'INCONCLUSIVE (post-fault harness error): {post_fault_error}'
    else:
        parts = [
            (
                f'{d.driver}: pre_orders={d.pre_retry_order_count},'
                f'post_rst_enq={d.post_rst_rerun_enqueued},'
                f'retry_replay={d.retry_command_replayed_same_id},'
                f'task_delta={d.final_task_count_delta},'
                f'done={d.rerun_task_completed},att={d.rerun_task_attempts}'
            )
            for d in driver_observations
        ]
        summary = (
            f'{"; ".join(parts)}; '
            f'ctrl(orders={control_order_count},not_rec={control_command_not_recorded},'
            f'rerun_created={control_rerun_task_created})'
        )
    if cleanup_errors:
        summary = f'{summary}; cleanup_errors={cleanup_errors}'

    record = RowRecord(
        row='L48-rerun-in',
        fault='Downstream reset_peer on COMMIT after rerun_task_in_async (psycopg + SQLAlchemy) + uncommitted control',
        invariant='command_result_async(parse_rerun_command_id) recovers RerunEnqueued after lost COMMIT reply; retry replays RerunKeyReplayed with 0 duplicates; rerun executes to COMPLETED; uncommitted control returns CommandNotRecorded',
        clients='Python',
        precondition='Source task failed with retain_rerun_input_default=True; caller persists str(command_id) and uses idempotency_key',
        verdict=decision.verdict,
        calibrated=False,
        summary=summary,
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        doc_limit_ref=decision.doc_limit_ref,
        metrics={
            'setup_error': setup_error,
            'post_fault_error': post_fault_error,
            'drivers': [
                {
                    'driver': d.driver,
                    'source_failed_with_retained_input': d.source_failed_with_retained_input,
                    'downstream_reset_toxic_active': d.downstream_reset_toxic_active,
                    'commit_raised': d.commit_raised,
                    'pre_retry_order_count': d.pre_retry_order_count,
                    'post_rst_rerun_enqueued': d.post_rst_rerun_enqueued,
                    'retry_command_replayed_same_id': d.retry_command_replayed_same_id,
                    'final_order_count': d.final_order_count,
                    'final_task_count_delta': d.final_task_count_delta,
                    'rerun_task_completed': d.rerun_task_completed,
                    'rerun_task_result_exact': d.rerun_task_result_exact,
                    'rerun_task_attempts': d.rerun_task_attempts,
                }
                for d in driver_observations
            ],
            'control': {
                'order_count': control_order_count,
                'command_not_recorded': control_command_not_recorded,
                'rerun_task_created': control_rerun_task_created,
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
        pytest.fail(
            f'L48-rerun-in cleanup errors beside verdict {record.verdict.value}: {cleanup_errors}',
        )
