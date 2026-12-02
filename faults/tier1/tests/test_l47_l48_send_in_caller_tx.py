"""Fault Rows L47 and L48 (Python, Rust, TypeScript): transactional ``send_in`` and ``rerun_task_in`` under connection resets.

Each ``(cell, client, driver)`` has its own manifest row ID, pytest test, per-driver uncommitted
control (for L48), and independent ``RowRecord`` across all six supported driver adapters:
- Python: ``psycopg``, ``sqlalchemy`` (in process)
- Rust: ``sqlx``, ``tokio-postgres`` (``client-rust`` ``ctl``)
- TypeScript: ``pg``, ``postgres-js`` (``client-ts`` ``ctl``)

Every driver runs the same steps through one ``CallerTxPort`` and reports each caller transaction
as one ``CallerTxOutcome`` (``faults/tier1/harness/caller_tx.py``): the failed phase (connect,
``BEGIN``, the order insert, the send, ``COMMIT``) and the kind of its error. One rule maps the
outcomes of all six drivers: a lost connection or a driver failure is operational (INCONCLUSIVE),
a refusal of horsies or a SQL error is a product fact (RED path).

While a faulted transaction is open, the row samples ``pg_stat_activity`` and requires exactly one
backend of the transaction's application name, ``idle in transaction``, connected from the
Toxiproxy address: the fault hits that driver's connection, and the later "backend gone" check has
a present sample before it.

Cells covered per driver:
- ``L47-*`` (``send-in/conn-lost-before-commit``): an order row and a send in one transaction over
  ``producer-pg``; ``CommandNotRecorded`` and ``0`` orders while it is open; Toxiproxy ``upstream``
  ``reset_peer`` so ``COMMIT`` fails before it reaches the server. Proves atomic rollback (``0``
  orders, ``CommandNotRecorded``, ``0`` tasks), then retries the whole transaction with the same key
  (one commit of both, one task) and replays the key in a third transaction.
- ``L48-send-in-*`` (``send-in/lost-commit-reply``): ``downstream`` ``reset_peer`` on ``COMMIT``, so
  the server commits while the caller's ``COMMIT`` fails on a lost connection (proven by the active
  toxic read-back, the ``COMMIT`` connection error and the committed order row). After the backend
  is gone, ``command_result`` recovers ``TaskEnqueued``; the keyed retry replays ``TaskKeyReplayed``
  with one task per key; a per-driver uncommitted control (``upstream`` ``reset_peer``) returns
  ``CommandNotRecorded``.
- ``L48-rerun-in-*`` (``rerun-in-caller-tx/lost-commit-reply``): the same steps for
  ``rerun_task_in`` on a seeded failed source task (``RerunEnqueued``, ``RerunKeyReplayed``, 2 tasks
  in all: source and rerun).

The task's completion, exact value and single attempt are sanity gates: the fault on the producer
connection cannot reach the worker's execution.
"""

from __future__ import annotations

import asyncio
import json
import time
import urllib.parse
from collections.abc import Awaitable, Callable, Coroutine, Mapping
from dataclasses import dataclass, field, fields
from datetime import timedelta
from enum import Enum
from typing import Any, Final, Literal, Protocol
from uuid import UUID

import psycopg
import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError, SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncConnection, create_async_engine
from sqlalchemy.pool import NullPool

from horsies import (
    AppTransaction,
    CommandApplied,
    CommandNotRecorded,
    CommandPending,
    CommandRefused,
    ConnectionLostSqlState,
    Err,
    Failed,
    Horsies,
    MalformedSqlState,
    NoSqlState,
    Ok,
    Queued,
    RerunCommand,
    RerunEnqueued,
    RerunEnqueuePolicy,
    RerunInHandleConnectFailed,
    RerunInStatementFailed,
    RerunKeyReplayed,
    Result,
    SameAsHorsiesDatabase,
    ServerSqlState,
    Succeeded,
    TaskEnqueued,
    TaskError,
    TaskKeyReplayed,
    TaskSendInHandleConnectFailed,
    TaskSendInStatementFailed,
    is_ok,
)

from faults.tier1.app import instance
from faults.tier1.app.config import build_app_config
from faults.tier1.harness.caller_tx import (
    CallerTxOutcome,
    CommandIdNotParsed,
    CommandRead,
    OpenBackendProof,
    ReadNotRecorded,
    ReadPending,
    ReadRefused,
    ReadRerunEnqueued,
    ReadRerunKeyReplayed,
    ReadTaskEnqueued,
    ReadTaskKeyReplayed,
    ResultFailed,
    ResultRead,
    ResultReadFailed,
    ResultSucceeded,
    TerminalTask,
    TxCommitFailed,
    TxCommitted,
    TxErrorKind,
    TxNotOpened,
    TxPhase,
    TxPhaseError,
    TxSendNotQueued,
    CtlReplyMalformed,
    decide_open_backend,
    gated_step_facts,
    kind_of_sqlstate,
    parse_command_read,
    parse_open_marker,
    parse_result_read,
    parse_task_id,
    parse_task_ids,
    parse_terminal_task,
    parse_tx_outcome,
    ungated_step_facts,
)
from faults.tier1.harness.db import count_send_in_orders, sample_app_backends, wait_app_backends_gone
from faults.tier1.harness.invariants import ExitExpectation
from faults.tier1.harness.public_api import (
    MonitoringReadError,
    list_task_ids_by_name,
    wait_task_detail,
)
from faults.tier1.harness.report import RowRecord
from faults.tier1.harness.toxiproxy import StreamDirection
from faults.tier1.harness.verdicts import (
    L37Client,
    L47Observation,
    L48RerunInObservation,
    L48SendInObservation,
    VerdictDecision,
    decide_l47_verdict,
    decide_l48_rerun_in_verdict,
    decide_l48_send_in_verdict,
)
from faults.tier1.tests.conftest import FaultEnv
from faults.tier1.tests.test_l37_client_workers import (
    CTL_WAIT_TASKS_OVERHEAD_S,
    ClientSpec,
    _build_client_spec,
    _ctl_json,
    _derive_client_db_url,
    _finalize_client_row,
    _prepare_client_environment,
    _start_client_worker_ready,
    _stop_client_helper,
)

type PythonDriver = Literal['psycopg', 'sqlalchemy']
type ClientDriver = Literal['sqlx', 'tokio-postgres', 'pg', 'postgres-js']

APP_DB_NAME: Final = 'core'
PRODUCER_PROXY_NAME: Final = 'producer-pg'
PRODUCER_PROXY_SERVICE: Final = 'toxiproxy'
TASK_TERMINAL_TIMEOUT_S: Final = 30.0
BACKEND_GONE_TIMEOUT_S: Final = 10.0
RESET_PEER_IMMEDIATE_TIMEOUT_MS: Final = 0
RESET_TOXICITY: Final = 1.0
RESULT_WAIT_MS: Final = 5_000
RERUN_SEED_ERROR_CODE: Final = 'L48_SEED_FAILURE'
# The rerun policy of every client's rows: a 30-day retention class, the input kept, a 24-hour
# reservation window (the same values in the Rust and TypeScript ctl).
RERUN_RETENTION_DAYS: Final = 30
RERUN_RESERVATION_HOURS: Final = 24

# Bounds of one caller transaction. A ctl read (command-result, list-task-ids, task-result, a
# send) has CTL_READ_TIMEOUT_S; it must exceed RESULT_WAIT_MS. The probes while a transaction is
# open (a server sample, one command read, an order count, the toxic install) have
# OPEN_TX_PROBE_TIMEOUT_S. The ctl waits TX_COMMIT_GATE_WAIT_S for the commit gate, more than the
# probes. TX_OPEN_TIMEOUT_S bounds connect, BEGIN, the insert and the send; TX_FINISH_MARGIN_S
# bounds COMMIT and the close. The docker exec of the ctl outlives all the steps it runs.
CTL_READ_TIMEOUT_S: Final = 20.0
OPEN_TX_PROBE_TIMEOUT_S: Final = 2 * CTL_READ_TIMEOUT_S
TX_GATE_MARGIN_S: Final = 5.0
TX_COMMIT_GATE_WAIT_S: Final = OPEN_TX_PROBE_TIMEOUT_S + TX_GATE_MARGIN_S
TX_OPEN_TIMEOUT_S: Final = 30.0
TX_FINISH_MARGIN_S: Final = 15.0
CTL_GATED_TX_TIMEOUT_S: Final = TX_OPEN_TIMEOUT_S + TX_COMMIT_GATE_WAIT_S + TX_FINISH_MARGIN_S
CTL_UNGATED_TX_TIMEOUT_S: Final = TX_OPEN_TIMEOUT_S + TX_FINISH_MARGIN_S
CTL_TX_DRAIN_TIMEOUT_S: Final = TX_FINISH_MARGIN_S
MARKER_POLL_S: Final = 0.05
assert CTL_READ_TIMEOUT_S * 1000 > RESULT_WAIT_MS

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


class CallerTaskKind(str, Enum):
    """The task of a caller-transaction step, by its ctl name."""

    L47 = 'l47'
    L48_SEND_IN = 'l48_send_in'
    L48_RERUN = 'l48_rerun'


type KeyedSendKind = Literal[CallerTaskKind.L47, CallerTaskKind.L48_SEND_IN]

TASK_NAMES: Final[Mapping[CallerTaskKind, str]] = {
    CallerTaskKind.L47: 'fault_l47_send_in_echo',
    CallerTaskKind.L48_SEND_IN: 'fault_l48_send_in_echo',
    CallerTaskKind.L48_RERUN: 'fault_l48_rerun_source',
}


class OnConflict(Enum):
    FAIL = 'false'
    DO_NOTHING = 'true'


@dataclass(frozen=True, slots=True)
class SkipOrder:
    """The transaction writes no order row."""


@dataclass(frozen=True, slots=True)
class InsertOrder:
    order_key: str
    on_conflict: OnConflict


type OrderInsert = SkipOrder | InsertOrder


@dataclass(frozen=True, slots=True)
class SendInTx:
    app_name: str
    kind: Literal[CallerTaskKind.L47, CallerTaskKind.L48_SEND_IN]
    order: OrderInsert
    idem_key: str
    label: str


@dataclass(frozen=True, slots=True)
class RerunInTx:
    app_name: str
    source_task_id: str
    order: OrderInsert
    idem_key: str


type TxSpec = SendInTx | RerunInTx
type OnOpen = Callable[[str], Awaitable[None]]


@dataclass(frozen=True, slots=True)
class Ungated:
    """Commit at once after the send."""


@dataclass(frozen=True, slots=True)
class Gated:
    """Run ``on_open`` with the command id while the transaction is open, then commit.

    ``marker`` names the ready marker and the commit gate of a client ctl.
    """

    marker: str
    on_open: OnOpen


type TxGate = Ungated | Gated


class CallerStepError(RuntimeError):
    """A step of a row that cannot go on: its transaction never opened, or its gate was not released."""


class CallerTxPort(Protocol):
    """The steps that a row runs on one driver: in process (Python) or through a client ctl."""

    async def run_tx(self, spec: TxSpec, gate: TxGate) -> CallerTxOutcome: ...

    async def read_command(self, kind: CallerTaskKind, command_id: str) -> CommandRead: ...

    async def task_ids(self, kind: CallerTaskKind) -> frozenset[str]: ...

    async def wait_terminal(self, kind: CallerTaskKind, task_id: str) -> TerminalTask: ...

    async def read_result(self, kind: CallerTaskKind, task_id: str) -> ResultRead: ...

    async def keyed_send(self, kind: KeyedSendKind, idem_key: str, label: str) -> str: ...

    async def send_rerun_source(self, run_id: str, case_id: str, label: str) -> str: ...

    def register_keyed_task(self, kind: KeyedSendKind, idem_key: str, label: str, task_id: str) -> None: ...


@dataclass(slots=True)
class RowContext:
    """The state of one row run that every step shares: ``db_url`` is the direct URL of the
    caller's database."""

    fault_env: FaultEnv
    row_id: str
    run_id: str
    db_url: str
    tracked_task_ids: list[str] = field(default_factory=list[str])
    opened_app_names: list[str] = field(default_factory=list[str])
    cleanup_errors: list[str] = field(default_factory=list[str])

    def app_name(self, step: str) -> str:
        """A unique ``application_name`` for one transaction of this row (recorded for cleanup)."""
        name = f'fault_{step}_{self.run_id[-10:]}'
        self.opened_app_names.append(name)
        return name


# --------------------------------------------------------------------------- #
# Shared helpers
# --------------------------------------------------------------------------- #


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


def _restore_producer_proxy_checked(fault_env: FaultEnv, cleanup_errors: list[str], *, label: str) -> None:
    """Clear toxics, re-enable ``producer-pg``, and verify via read-back."""
    try:
        fault_env.toxiproxy.clear_toxics(PRODUCER_PROXY_NAME)
        fault_env.toxiproxy.set_enabled(PRODUCER_PROXY_NAME, True)
        proxy = fault_env.toxiproxy.get_proxy(PRODUCER_PROXY_NAME)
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
        PRODUCER_PROXY_NAME,
        timeout_ms=RESET_PEER_IMMEDIATE_TIMEOUT_MS,
        stream=stream,
        name=toxic_name,
        toxicity=RESET_TOXICITY,
    )
    proxy = fault_env.toxiproxy.get_proxy(PRODUCER_PROXY_NAME)
    return any(
        t.get('name') == toxic_name
        and t.get('type') == 'reset_peer'
        and t.get('stream') == stream
        for t in proxy.get('toxics', [])
    )


async def _prove_open_backend(ctx: RowContext, app_name: str) -> OpenBackendProof:
    """Sample the server while a transaction of ``app_name`` is open: one backend, ``idle in
    transaction``, connected from the proxy."""
    rows = await asyncio.to_thread(sample_app_backends, ctx.db_url, application_name=app_name)
    proxy_addresses = await asyncio.to_thread(
        ctx.fault_env.docker.service_ip_addresses,
        PRODUCER_PROXY_SERVICE,
    )
    return decide_open_backend(rows, proxy_addresses)


async def _backend_gone(ctx: RowContext, app_name: str) -> bool:
    return await asyncio.to_thread(
        wait_app_backends_gone,
        ctx.db_url,
        application_name=app_name,
        timeout_s=BACKEND_GONE_TIMEOUT_S,
    )


async def _order_count(ctx: RowContext, order_key: str) -> int:
    return await asyncio.to_thread(count_send_in_orders, ctx.db_url, order_key=order_key)


async def _install_toxic(ctx: RowContext, *, toxic_name: str, stream: StreamDirection) -> bool:
    return await asyncio.to_thread(
        _install_reset_peer_proven,
        ctx.fault_env,
        toxic_name=toxic_name,
        stream=stream,
    )


async def _run_faulted_tx(
    port: CallerTxPort,
    ctx: RowContext,
    spec: TxSpec,
    gate: Gated,
) -> CallerTxOutcome:
    """Run one gated transaction, then clear and read back the proxy toxics in every case."""
    try:
        return await port.run_tx(spec, gate)
    finally:
        await asyncio.to_thread(
            _restore_producer_proxy_checked,
            ctx.fault_env,
            ctx.cleanup_errors,
            label=f'{ctx.row_id} after {gate.marker}',
        )


async def _verify_all_opened_backends_gone(ctx: RowContext) -> None:
    """Verify every caller connection opened during the row has left ``pg_stat_activity``."""
    for app_name in dict.fromkeys(ctx.opened_app_names):
        try:
            if not await _backend_gone(ctx, app_name):
                ctx.cleanup_errors.append(f'{ctx.row_id}: leftover backend still active for {app_name!r}')
        except _OPERATIONAL_ERRORS as exc:
            ctx.cleanup_errors.append(
                f'{ctx.row_id}: backend cleanup check failed for {app_name!r}: {type(exc).__name__}: {exc}',
            )


def _error_text(exc: BaseException) -> str:
    return f'{type(exc).__name__}: {exc}'


# --------------------------------------------------------------------------- #
# L47: send-in/conn-lost-before-commit
# --------------------------------------------------------------------------- #


@dataclass(slots=True)
class L47Facts:
    """The facts of one L47 run, filled step by step; ``L47Observation`` freezes them."""

    send_in_queued: bool = False
    main_send_error: str | None = None
    open_backend: OpenBackendProof | None = None
    open_tx_command_not_recorded: bool = False
    open_tx_order_count: int | None = None
    upstream_reset_toxic_active: bool = False
    commit_connection_error: bool = False
    commit_error: str | None = None
    backend_gone_after_drop: bool = False
    command_id_parsed: bool = False
    post_drop_order_count: int | None = None
    post_drop_command_not_recorded: bool = False
    post_drop_task_count: int | None = None
    retry_send_in_queued: bool = False
    retry_committed: bool = False
    retry_operational_error: str | None = None
    retry_product_error: str | None = None
    retry_order_count: int | None = None
    retry_command_enqueued: bool = False
    retry_task_count: int | None = None
    retry_task_completed: bool = False
    retry_task_result_exact: bool = False
    retry_task_attempts: int = 0
    replay_operational_error: str | None = None
    replay_product_error: str | None = None
    replay_returned_same_id: bool = False


@dataclass(frozen=True, slots=True)
class L47Keys:
    order_key: str
    idem_key: str
    label: str

    @property
    def expected_value(self) -> str:
        return f'l47_ok:{self.label}'


async def _l47_main_attempt(port: CallerTxPort, ctx: RowContext, keys: L47Keys, facts: L47Facts) -> str | None:
    """The faulted transaction: the command id of its send, or ``None`` when the send was not queued.

    Raises ``CallerStepError`` when the transaction never opened or its gate was not released.
    """
    app_name = ctx.app_name('l47_main')
    opened: list[str] = []

    async def on_open(command_id: str) -> None:
        opened.append(command_id)
        facts.open_backend = await _prove_open_backend(ctx, app_name)
        read = await port.read_command(CallerTaskKind.L47, command_id)
        facts.open_tx_command_not_recorded = isinstance(read, ReadNotRecorded)
        facts.open_tx_order_count = await _order_count(ctx, keys.order_key)
        ctx.fault_env.mark_fault_injected(f'{ctx.row_id} upstream reset_peer before COMMIT')
        facts.upstream_reset_toxic_active = await _install_toxic(
            ctx,
            toxic_name=f'l47_up_rst_{ctx.run_id[-10:]}',
            stream='upstream',
        )

    spec = SendInTx(
        app_name=app_name,
        kind=CallerTaskKind.L47,
        order=InsertOrder(keys.order_key, OnConflict.FAIL),
        idem_key=keys.idem_key,
        label=keys.label,
    )
    step = gated_step_facts(await _run_faulted_tx(port, ctx, spec, Gated('l47_main', on_open)))
    facts.send_in_queued = step.queued
    facts.main_send_error = step.send_error
    facts.commit_connection_error = step.commit_connection_error
    facts.commit_error = step.commit_error
    if step.step_error is not None:
        raise CallerStepError(f'faulted transaction: {step.step_error}')
    facts.backend_gone_after_drop = await _backend_gone(ctx, app_name)
    return opened[0] if opened else None


async def _l47_after_drop(
    port: CallerTxPort,
    ctx: RowContext,
    keys: L47Keys,
    facts: L47Facts,
    *,
    command_id: str,
    before: frozenset[str],
) -> None:
    facts.post_drop_order_count = await _order_count(ctx, keys.order_key)
    read = await port.read_command(CallerTaskKind.L47, command_id)
    facts.command_id_parsed = not isinstance(read, CommandIdNotParsed)
    facts.post_drop_command_not_recorded = isinstance(read, ReadNotRecorded)
    facts.post_drop_task_count = len(await port.task_ids(CallerTaskKind.L47) - before)


async def _l47_retry(port: CallerTxPort, ctx: RowContext, keys: L47Keys, facts: L47Facts) -> str | None:
    """The keyed retry of the whole transaction: the id of the task it enqueued, or ``None``."""
    spec = SendInTx(
        app_name=ctx.app_name('l47_retry'),
        kind=CallerTaskKind.L47,
        order=InsertOrder(keys.order_key, OnConflict.FAIL),
        idem_key=keys.idem_key,
        label=keys.label,
    )
    step = ungated_step_facts(await port.run_tx(spec, Ungated()))
    facts.retry_send_in_queued = step.queued
    facts.retry_committed = step.committed
    facts.retry_operational_error = step.operational_error
    facts.retry_product_error = step.product_error
    facts.retry_order_count = await _order_count(ctx, keys.order_key)
    if step.operational_error is not None or step.command_id is None:
        return None
    match await port.read_command(CallerTaskKind.L47, step.command_id):
        case ReadTaskEnqueued(task_id=task_id) if task_id == step.command_id:
            facts.retry_command_enqueued = True
            return task_id
        case _:
            return None


async def _l47_check_task(
    port: CallerTxPort,
    ctx: RowContext,
    keys: L47Keys,
    facts: L47Facts,
    task_id: str,
) -> None:
    ctx.tracked_task_ids.append(task_id)
    terminal = await port.wait_terminal(CallerTaskKind.L47, task_id)
    facts.retry_task_completed = terminal.status == 'COMPLETED'
    facts.retry_task_attempts = terminal.attempt_count
    result = await port.read_result(CallerTaskKind.L47, task_id)
    facts.retry_task_result_exact = result == ResultSucceeded(value=keys.expected_value)


async def _l47_replay(
    port: CallerTxPort,
    ctx: RowContext,
    keys: L47Keys,
    facts: L47Facts,
    task_id: str,
) -> None:
    """A third transaction with the same key (no order row) and a plain keyed send: both replay
    ``task_id``. Its own operational error is recorded apart from the main steps."""
    spec = SendInTx(
        app_name=ctx.app_name('l47_replay'),
        kind=CallerTaskKind.L47,
        order=SkipOrder(),
        idem_key=keys.idem_key,
        label=keys.label,
    )
    try:
        step = ungated_step_facts(await port.run_tx(spec, Ungated()))
        facts.replay_operational_error = step.operational_error
        facts.replay_product_error = step.product_error
        if step.operational_error is not None or not step.committed or step.command_id is None:
            return
        read = await port.read_command(CallerTaskKind.L47, step.command_id)
        keyed = await port.keyed_send(CallerTaskKind.L47, keys.idem_key, keys.label)
    except _OPERATIONAL_ERRORS as exc:
        facts.replay_operational_error = _error_text(exc)
        return
    facts.replay_returned_same_id = read == ReadTaskKeyReplayed(task_id=task_id) and keyed == task_id


async def _run_l47_steps(port: CallerTxPort, ctx: RowContext, facts: L47Facts) -> None:
    keys = L47Keys(
        order_key=f'l47_{ctx.run_id}',
        idem_key=f'l47_key_{ctx.run_id}',
        label=f'l47_{ctx.run_id}',
    )
    before = await port.task_ids(CallerTaskKind.L47)
    command_id = await _l47_main_attempt(port, ctx, keys, facts)
    if command_id is None:
        return
    await _l47_after_drop(port, ctx, keys, facts, command_id=command_id, before=before)
    task_id = await _l47_retry(port, ctx, keys, facts)
    if task_id is not None:
        await _l47_check_task(port, ctx, keys, facts, task_id)
        await _l47_replay(port, ctx, keys, facts, task_id)
        port.register_keyed_task(CallerTaskKind.L47, keys.idem_key, keys.label, task_id)
    after = await port.task_ids(CallerTaskKind.L47)
    facts.retry_task_count = len(after - before)
    ctx.tracked_task_ids.extend(sorted(after - before))


def _l47_observation(
    facts: L47Facts,
    *,
    driver: str,
    setup_failed: bool,
    post_fault_error: str | None,
) -> L47Observation:
    return L47Observation(
        driver=driver,
        send_in_queued=facts.send_in_queued,
        open_tx_command_not_recorded=facts.open_tx_command_not_recorded,
        open_tx_order_count=facts.open_tx_order_count,
        open_backend_proven=facts.open_backend is OpenBackendProof.PROVEN,
        upstream_reset_toxic_active=facts.upstream_reset_toxic_active,
        commit_connection_error=facts.commit_connection_error,
        backend_gone_after_drop=facts.backend_gone_after_drop,
        command_id_parsed=facts.command_id_parsed,
        post_drop_order_count=facts.post_drop_order_count,
        post_drop_command_not_recorded=facts.post_drop_command_not_recorded,
        post_drop_task_count=facts.post_drop_task_count,
        retry_send_in_queued=facts.retry_send_in_queued,
        retry_committed=facts.retry_committed,
        retry_operational_error=facts.retry_operational_error,
        retry_order_count=facts.retry_order_count,
        retry_command_enqueued=facts.retry_command_enqueued,
        retry_task_count=facts.retry_task_count,
        retry_task_completed=facts.retry_task_completed,
        retry_task_result_exact=facts.retry_task_result_exact,
        retry_task_attempts=facts.retry_task_attempts,
        replay_operational_error=facts.replay_operational_error,
        replay_returned_same_id=facts.replay_returned_same_id,
        setup_failed=setup_failed,
        post_fault_error=post_fault_error,
    )


# --------------------------------------------------------------------------- #
# L48: send-in/lost-commit-reply and rerun-in-caller-tx/lost-commit-reply
# --------------------------------------------------------------------------- #


@dataclass(slots=True)
class L48MainFacts:
    """The main-step facts of one L48 run (send-in or rerun-in)."""

    source_failed_with_seed_error: bool = False
    queued: bool = False
    main_send_error: str | None = None
    open_backend: OpenBackendProof | None = None
    downstream_reset_toxic_active: bool = False
    commit_connection_error: bool = False
    commit_error: str | None = None
    backend_gone_after_rst: bool = False
    command_id_parsed: bool = False
    pre_retry_order_count: int | None = None
    post_rst_enqueued: bool = False
    retry_queued: bool = False
    retry_committed: bool = False
    retry_operational_error: str | None = None
    retry_product_error: str | None = None
    retry_command_replayed_same_id: bool = False
    task_count_delta: int | None = None
    task_completed: bool = False
    task_result_exact: bool = False
    task_attempts: int = 0


@dataclass(slots=True)
class L48ControlFacts:
    """The facts of one L48 uncommitted control."""

    source_failed_with_seed_error: bool = False
    queued: bool = False
    send_error: str | None = None
    open_backend: OpenBackendProof | None = None
    upstream_reset_toxic_active: bool = False
    commit_connection_error: bool = False
    commit_error: str | None = None
    backend_gone: bool = False
    command_id_parsed: bool = False
    order_count: int | None = None
    command_not_recorded: bool = False
    unexpected_task_count: int | None = None


@dataclass(frozen=True, slots=True)
class L48Cell:
    """What differs between L48-send-in and L48-rerun-in: the task kind, the tag of names, the
    expected task delta of the main steps, and the expected result value prefix."""

    kind: Literal[CallerTaskKind.L48_SEND_IN, CallerTaskKind.L48_RERUN]
    tag: str
    value_prefix: str


L48_SEND_IN_CELL: Final = L48Cell(CallerTaskKind.L48_SEND_IN, 'l48s', 'l48_send_in_ok')
L48_RERUN_IN_CELL: Final = L48Cell(CallerTaskKind.L48_RERUN, 'l48r', 'l48_rerun_ok')


@dataclass(frozen=True, slots=True)
class SendInSubject:
    """An L48 step that sends the echo task."""


@dataclass(frozen=True, slots=True)
class RerunSubject:
    """An L48 step that reruns the failed source task ``source_id``."""

    source_id: str


type L48Subject = SendInSubject | RerunSubject


async def _l48_subject(
    port: CallerTxPort,
    ctx: RowContext,
    cell: L48Cell,
    *,
    case_id: str,
    label: str,
) -> tuple[L48Subject, bool]:
    """The subject of an L48 step and whether its precondition holds: a send needs nothing; a rerun
    seeds its source task and waits until it fails with the seed code."""
    match cell.kind:
        case CallerTaskKind.L48_SEND_IN:
            return SendInSubject(), True
        case CallerTaskKind.L48_RERUN:
            source_id = await port.send_rerun_source(ctx.run_id, case_id, label)
            ctx.tracked_task_ids.append(source_id)
            terminal = await port.wait_terminal(CallerTaskKind.L48_RERUN, source_id)
            seeded = terminal.status == 'FAILED' and terminal.error_code == RERUN_SEED_ERROR_CODE
            return RerunSubject(source_id), seeded


def _l48_spec(subject: L48Subject, *, app_name: str, order: OrderInsert, idem_key: str, label: str) -> TxSpec:
    """The transaction of one L48 step. Pure."""
    match subject:
        case SendInSubject():
            return SendInTx(app_name=app_name, kind=CallerTaskKind.L48_SEND_IN, order=order, idem_key=idem_key, label=label)
        case RerunSubject(source_id=source_id):
            return RerunInTx(app_name=app_name, source_task_id=source_id, order=order, idem_key=idem_key)


def _l48_applied(subject: L48Subject, read: CommandRead, *, command_id: str) -> bool:
    """Whether ``read`` is the applied answer of the first L48 transaction. Pure."""
    match (subject, read):
        case (SendInSubject(), ReadTaskEnqueued(task_id=task_id)):
            return task_id == command_id
        case (RerunSubject(source_id=source_id), ReadRerunEnqueued(task_id=task_id, source_task_id=src, rerun_root_task_id=root)):
            return task_id == command_id and src == source_id and root == source_id
        case _:
            return False


def _l48_replayed(subject: L48Subject, read: CommandRead, *, first_task_id: str) -> bool:
    """Whether ``read`` is the key replay of the first L48 transaction. Pure."""
    match (subject, read):
        case (SendInSubject(), ReadTaskKeyReplayed(task_id=task_id)):
            return task_id == first_task_id
        case (RerunSubject(), ReadRerunKeyReplayed(task_id=task_id)):
            return task_id == first_task_id
        case _:
            return False


async def _l48_main_attempt(
    port: CallerTxPort,
    ctx: RowContext,
    cell: L48Cell,
    facts: L48MainFacts,
    spec_of: Callable[[str], TxSpec],
) -> str | None:
    """The faulted transaction (downstream reset on ``COMMIT``): its command id, or ``None`` when
    the send was not queued. Raises ``CallerStepError`` when it never opened."""
    app_name = ctx.app_name(f'{cell.tag}_main')
    opened: list[str] = []

    async def on_open(command_id: str) -> None:
        opened.append(command_id)
        facts.open_backend = await _prove_open_backend(ctx, app_name)
        ctx.fault_env.mark_fault_injected(f'{ctx.row_id} downstream reset_peer on COMMIT')
        facts.downstream_reset_toxic_active = await _install_toxic(
            ctx,
            toxic_name=f'{cell.tag}_dn_rst_{ctx.run_id[-10:]}',
            stream='downstream',
        )

    outcome = await _run_faulted_tx(port, ctx, spec_of(app_name), Gated(f'{cell.tag}_main', on_open))
    step = gated_step_facts(outcome)
    facts.queued = step.queued
    facts.main_send_error = step.send_error
    facts.commit_connection_error = step.commit_connection_error
    facts.commit_error = step.commit_error
    if step.step_error is not None:
        raise CallerStepError(f'faulted transaction: {step.step_error}')
    facts.backend_gone_after_rst = await _backend_gone(ctx, app_name)
    return opened[0] if opened else None


async def _l48_retry(
    port: CallerTxPort,
    ctx: RowContext,
    cell: L48Cell,
    facts: L48MainFacts,
    *,
    subject: L48Subject,
    spec_of: Callable[[str], TxSpec],
    first_task_id: str | None,
    keys: tuple[str, str],
) -> None:
    """The keyed retry: it replays the first task; for a send, a plain keyed send replays it too."""
    step = ungated_step_facts(await port.run_tx(spec_of(ctx.app_name(f'{cell.tag}_retry')), Ungated()))
    facts.retry_queued = step.queued
    facts.retry_committed = step.committed
    facts.retry_operational_error = step.operational_error
    facts.retry_product_error = step.product_error
    if step.operational_error is not None or step.command_id is None or first_task_id is None:
        return
    read = await port.read_command(cell.kind, step.command_id)
    match subject:
        case SendInSubject():
            idem_key, label = keys
            probe_ok = await port.keyed_send(CallerTaskKind.L48_SEND_IN, idem_key, label) == first_task_id
        case RerunSubject():
            probe_ok = True
    facts.retry_command_replayed_same_id = _l48_replayed(subject, read, first_task_id=first_task_id) and probe_ok


async def _l48_check_task(
    port: CallerTxPort,
    ctx: RowContext,
    cell: L48Cell,
    facts: L48MainFacts,
    *,
    task_id: str,
    label: str,
) -> None:
    ctx.tracked_task_ids.append(task_id)
    terminal = await port.wait_terminal(cell.kind, task_id)
    facts.task_completed = terminal.status == 'COMPLETED'
    facts.task_attempts = terminal.attempt_count
    result = await port.read_result(cell.kind, task_id)
    facts.task_result_exact = result == ResultSucceeded(value=f'{cell.value_prefix}:{label}')


async def _run_l48_main_steps(port: CallerTxPort, ctx: RowContext, cell: L48Cell, facts: L48MainFacts) -> None:
    order_key = f'{cell.tag}_ord_{ctx.run_id}'
    idem_key = f'{cell.tag}_key_{ctx.run_id}'
    label = f'{cell.tag}_{ctx.run_id}'
    before = await port.task_ids(cell.kind)
    subject, facts.source_failed_with_seed_error = await _l48_subject(
        port, ctx, cell, case_id=f'{cell.tag}_main', label=label,
    )

    def spec_of(on_conflict: OnConflict) -> Callable[[str], TxSpec]:
        order = InsertOrder(order_key, on_conflict)
        return lambda app_name: _l48_spec(subject, app_name=app_name, order=order, idem_key=idem_key, label=label)

    command_id = await _l48_main_attempt(port, ctx, cell, facts, spec_of(OnConflict.FAIL))
    if command_id is None:
        return
    facts.pre_retry_order_count = await _order_count(ctx, order_key)
    read = await port.read_command(cell.kind, command_id)
    facts.command_id_parsed = not isinstance(read, CommandIdNotParsed)
    facts.post_rst_enqueued = _l48_applied(subject, read, command_id=command_id)
    first_task_id = command_id if facts.post_rst_enqueued else None
    await _l48_retry(
        port, ctx, cell, facts,
        subject=subject,
        spec_of=spec_of(OnConflict.DO_NOTHING),
        first_task_id=first_task_id,
        keys=(idem_key, label),
    )
    if first_task_id is not None:
        await _l48_check_task(port, ctx, cell, facts, task_id=first_task_id, label=label)
        match subject:
            case SendInSubject():
                port.register_keyed_task(CallerTaskKind.L48_SEND_IN, idem_key, label, first_task_id)
            case RerunSubject():
                pass
    after = await port.task_ids(cell.kind)
    facts.task_count_delta = len(after - before)
    ctx.tracked_task_ids.extend(sorted(after - before))


async def _run_l48_control(port: CallerTxPort, ctx: RowContext, cell: L48Cell, facts: L48ControlFacts) -> None:
    """The uncommitted control: upstream reset before ``COMMIT``; ``CommandNotRecorded``, no order
    row, no new task (beside a seeded source)."""
    order_key = f'{cell.tag}_ctrl_ord_{ctx.run_id}'
    label = f'{cell.tag}_ctrl_{ctx.run_id}'
    before = await port.task_ids(cell.kind)
    subject, facts.source_failed_with_seed_error = await _l48_subject(
        port, ctx, cell, case_id=f'{cell.tag}_ctrl', label=label,
    )
    app_name = ctx.app_name(f'{cell.tag}_ctrl')
    opened: list[str] = []

    async def on_open(command_id: str) -> None:
        opened.append(command_id)
        facts.open_backend = await _prove_open_backend(ctx, app_name)
        facts.upstream_reset_toxic_active = await _install_toxic(
            ctx,
            toxic_name=f'{cell.tag}_ctrl_up_rst_{ctx.run_id[-10:]}',
            stream='upstream',
        )

    spec = _l48_spec(
        subject,
        app_name=app_name,
        order=InsertOrder(order_key, OnConflict.FAIL),
        idem_key=f'{cell.tag}_ctrl_key_{ctx.run_id}',
        label=label,
    )
    step = gated_step_facts(await _run_faulted_tx(port, ctx, spec, Gated(f'{cell.tag}_ctrl', on_open)))
    facts.queued = step.queued
    facts.send_error = step.send_error
    facts.commit_connection_error = step.commit_connection_error
    facts.commit_error = step.commit_error
    if step.step_error is not None:
        raise CallerStepError(f'control transaction: {step.step_error}')
    if not opened:
        return
    facts.backend_gone = await _backend_gone(ctx, app_name)
    facts.order_count = await _order_count(ctx, order_key)
    read = await port.read_command(cell.kind, opened[0])
    facts.command_id_parsed = not isinstance(read, CommandIdNotParsed)
    facts.command_not_recorded = isinstance(read, ReadNotRecorded)
    after = await port.task_ids(cell.kind)
    match subject:
        case SendInSubject():
            seeded: set[str] = set()
        case RerunSubject(source_id=source_id):
            seeded = {source_id}
    facts.unexpected_task_count = len(after - before - seeded)


def _l48_send_in_observation(
    main: L48MainFacts,
    control: L48ControlFacts,
    *,
    driver: str,
    setup_failed: bool,
    post_fault_error: str | None,
    control_error: str | None,
) -> L48SendInObservation:
    return L48SendInObservation(
        driver=driver,
        send_in_queued=main.queued,
        open_backend_proven=main.open_backend is OpenBackendProof.PROVEN,
        downstream_reset_toxic_active=main.downstream_reset_toxic_active,
        commit_connection_error=main.commit_connection_error,
        backend_gone_after_rst=main.backend_gone_after_rst,
        command_id_parsed=main.command_id_parsed,
        pre_retry_order_count=main.pre_retry_order_count,
        post_rst_command_enqueued=main.post_rst_enqueued,
        retry_send_in_queued=main.retry_queued,
        retry_committed=main.retry_committed,
        retry_operational_error=main.retry_operational_error,
        retry_command_replayed_same_id=main.retry_command_replayed_same_id,
        final_task_count=main.task_count_delta,
        task_completed=main.task_completed,
        task_result_exact=main.task_result_exact,
        task_attempts=main.task_attempts,
        control_send_in_queued=control.queued,
        control_open_backend_proven=control.open_backend is OpenBackendProof.PROVEN,
        control_upstream_reset_toxic_active=control.upstream_reset_toxic_active,
        control_commit_connection_error=control.commit_connection_error,
        control_backend_gone=control.backend_gone,
        control_command_id_parsed=control.command_id_parsed,
        control_order_count=control.order_count,
        control_command_not_recorded=control.command_not_recorded,
        control_task_count=control.unexpected_task_count,
        setup_failed=setup_failed,
        post_fault_error=post_fault_error,
        control_error=control_error,
    )


def _l48_rerun_in_observation(
    main: L48MainFacts,
    control: L48ControlFacts,
    *,
    driver: str,
    setup_failed: bool,
    post_fault_error: str | None,
    control_error: str | None,
) -> L48RerunInObservation:
    return L48RerunInObservation(
        driver=driver,
        source_failed_with_seed_error=main.source_failed_with_seed_error,
        rerun_in_queued=main.queued,
        open_backend_proven=main.open_backend is OpenBackendProof.PROVEN,
        downstream_reset_toxic_active=main.downstream_reset_toxic_active,
        commit_connection_error=main.commit_connection_error,
        backend_gone_after_rst=main.backend_gone_after_rst,
        command_id_parsed=main.command_id_parsed,
        pre_retry_order_count=main.pre_retry_order_count,
        post_rst_rerun_enqueued=main.post_rst_enqueued,
        retry_rerun_in_queued=main.retry_queued,
        retry_committed=main.retry_committed,
        retry_operational_error=main.retry_operational_error,
        retry_command_replayed_same_id=main.retry_command_replayed_same_id,
        final_task_count_delta=main.task_count_delta,
        rerun_task_completed=main.task_completed,
        rerun_task_result_exact=main.task_result_exact,
        rerun_task_attempts=main.task_attempts,
        control_source_failed_with_seed_error=control.source_failed_with_seed_error,
        control_rerun_in_queued=control.queued,
        control_open_backend_proven=control.open_backend is OpenBackendProof.PROVEN,
        control_upstream_reset_toxic_active=control.upstream_reset_toxic_active,
        control_commit_connection_error=control.commit_connection_error,
        control_backend_gone=control.backend_gone,
        control_command_id_parsed=control.command_id_parsed,
        control_order_count=control.order_count,
        control_command_not_recorded=control.command_not_recorded,
        control_unexpected_task_count=control.unexpected_task_count,
        setup_failed=setup_failed,
        post_fault_error=post_fault_error,
        control_error=control_error,
    )


# --------------------------------------------------------------------------- #
# Cells: steps, observation, labels
# --------------------------------------------------------------------------- #


class Cell(Enum):
    L47 = 'send-in/conn-lost-before-commit'
    L48_SEND_IN = 'send-in/lost-commit-reply'
    L48_RERUN_IN = 'rerun-in-caller-tx/lost-commit-reply'


@dataclass(frozen=True, slots=True)
class CellLabels:
    fault: str
    invariant: str
    precondition: str


def _cell_labels(cell: Cell, who: str) -> CellLabels:
    match cell:
        case Cell.L47:
            return CellLabels(
                fault=f'Upstream reset_peer on COMMIT after send_in ({who}) before the server receives COMMIT',
                invariant=(
                    'Neither the order row nor the task survives the uncommitted reset; CommandNotRecorded; '
                    'the keyed retry commits both once and the key replays (sanity: the task completes once '
                    'with its exact value)'
                ),
                precondition=(
                    f'Order row + send_in in one {who} transaction over producer-pg; one backend of the '
                    f'transaction, idle in transaction, from the proxy address while it is open'
                ),
            )
        case Cell.L48_SEND_IN:
            return CellLabels(
                fault=(
                    f'Downstream reset_peer on COMMIT after send_in ({who}) + paired upstream reset_peer '
                    f'uncommitted control (firing inferred from the active toxic + COMMIT connection error + '
                    f'committed order row)'
                ),
                invariant=(
                    'command_result(parse_command_id) recovers TaskEnqueued after the lost COMMIT reply; the '
                    'keyed retry replays TaskKeyReplayed with one task per key; the uncommitted control reads '
                    'CommandNotRecorded (sanity: the task completes once with its exact value)'
                ),
                precondition=(
                    f'Caller keeps the command id text and an idempotency key in a {who} transaction over '
                    f'producer-pg; one backend from the proxy address while it is open'
                ),
            )
        case Cell.L48_RERUN_IN:
            return CellLabels(
                fault=(
                    f'Downstream reset_peer on COMMIT after rerun_task_in ({who}) + paired upstream reset_peer '
                    f'uncommitted control (firing inferred from the active toxic + COMMIT connection error + '
                    f'committed order row)'
                ),
                invariant=(
                    'command_result(parse_rerun_command_id) recovers RerunEnqueued after the lost COMMIT reply; '
                    'the keyed retry replays RerunKeyReplayed with one rerun per key; the uncommitted control '
                    'reads CommandNotRecorded (sanity: the rerun completes once with its exact value)'
                ),
                precondition=(
                    f'Source task failed with {RERUN_SEED_ERROR_CODE} under kept rerun input; the caller keeps '
                    f'the command id text and an idempotency key in a {who} transaction over producer-pg'
                ),
            )


@dataclass(slots=True)
class CellRun:
    """The facts of one cell run and the errors of its phases."""

    l47: L47Facts = field(default_factory=L47Facts)
    main: L48MainFacts = field(default_factory=L48MainFacts)
    control: L48ControlFacts = field(default_factory=L48ControlFacts)
    post_fault_error: str | None = None
    control_error: str | None = None


async def _run_cell_steps(cell: Cell, port: CallerTxPort, ctx: RowContext, run: CellRun) -> None:
    """Run the steps of ``cell``: an operational error of the main steps and one of the control are
    recorded apart, so that a product fact of the main steps stays visible."""
    try:
        match cell:
            case Cell.L47:
                await _run_l47_steps(port, ctx, run.l47)
            case Cell.L48_SEND_IN:
                await _run_l48_main_steps(port, ctx, L48_SEND_IN_CELL, run.main)
            case Cell.L48_RERUN_IN:
                await _run_l48_main_steps(port, ctx, L48_RERUN_IN_CELL, run.main)
    except _OPERATIONAL_ERRORS as exc:
        run.post_fault_error = _error_text(exc)
    match cell:
        case Cell.L47:
            return
        case Cell.L48_SEND_IN | Cell.L48_RERUN_IN:
            l48_cell = L48_SEND_IN_CELL if cell is Cell.L48_SEND_IN else L48_RERUN_IN_CELL
            try:
                await _run_l48_control(port, ctx, l48_cell, run.control)
            except _OPERATIONAL_ERRORS as exc:
                run.control_error = _error_text(exc)


def _decide_cell(cell: Cell, run: CellRun, *, driver: str, setup_failed: bool) -> VerdictDecision:
    match cell:
        case Cell.L47:
            return decide_l47_verdict(
                _l47_observation(run.l47, driver=driver, setup_failed=setup_failed, post_fault_error=run.post_fault_error),
            )
        case Cell.L48_SEND_IN:
            return decide_l48_send_in_verdict(
                _l48_send_in_observation(
                    run.main, run.control,
                    driver=driver, setup_failed=setup_failed,
                    post_fault_error=run.post_fault_error, control_error=run.control_error,
                ),
            )
        case Cell.L48_RERUN_IN:
            return decide_l48_rerun_in_verdict(
                _l48_rerun_in_observation(
                    run.main, run.control,
                    driver=driver, setup_failed=setup_failed,
                    post_fault_error=run.post_fault_error, control_error=run.control_error,
                ),
            )


def _facts_metrics(facts: L47Facts | L48MainFacts | L48ControlFacts) -> dict[str, object]:
    return {
        name: (value.value if isinstance(value, Enum) else value)
        for name, value in ((f.name, getattr(facts, f.name)) for f in fields(facts))
    }


def _cell_metrics(cell: Cell, run: CellRun) -> dict[str, object]:
    match cell:
        case Cell.L47:
            return _facts_metrics(run.l47)
        case Cell.L48_SEND_IN | Cell.L48_RERUN_IN:
            return {**_facts_metrics(run.main), 'control': _facts_metrics(run.control)}


def _summary(
    decision: VerdictDecision,
    run: CellRun,
    *,
    setup_error: str | None,
    cleanup_errors: list[str],
) -> str:
    reason = f' [reason={decision.reason}]' if decision.reason else ''
    parts = [f'{decision.verdict.value}{reason}']
    if setup_error is not None:
        parts.append(f'setup_error={setup_error}')
    if run.post_fault_error is not None:
        parts.append(f'main_error={run.post_fault_error}')
    if run.control_error is not None:
        parts.append(f'control_error={run.control_error}')
    if decision.fault_proof:
        parts.append(decision.fault_proof)
    if cleanup_errors:
        parts.append(f'cleanup_errors={cleanup_errors}')
    return '; '.join(parts)


def _build_record(
    cell: Cell,
    run: CellRun,
    ctx: RowContext,
    *,
    who: str,
    driver: str,
    client: str,
    setup_error: str | None,
    started: float,
) -> RowRecord:
    decision = _decide_cell(cell, run, driver=driver, setup_failed=setup_error is not None)
    labels = _cell_labels(cell, who)
    return RowRecord(
        row=ctx.row_id,
        fault=labels.fault,
        invariant=labels.invariant,
        clients=who,
        precondition=labels.precondition,
        verdict=decision.verdict,
        calibrated=False,
        summary=_summary(decision, run, setup_error=setup_error, cleanup_errors=ctx.cleanup_errors),
        duration_s=round(time.monotonic() - started, 2),
        invariants_ok=True,
        fault_proof=decision.fault_proof,
        doc_limit_ref=decision.doc_limit_ref,
        metrics={
            'client': client,
            'driver': driver,
            'verdict_reason': decision.reason,
            'setup_error': setup_error,
            'post_fault_error': run.post_fault_error,
            'control_error': run.control_error,
            **_cell_metrics(cell, run),
            'cleanup_errors': ctx.cleanup_errors,
        },
    )


# --------------------------------------------------------------------------- #
# Python port: psycopg and SQLAlchemy in process
# --------------------------------------------------------------------------- #


def _python_sqlstate(exc: BaseException) -> str | None:
    """The SQLSTATE of a psycopg error, also under a SQLAlchemy ``DBAPIError``. Pure."""
    match exc:
        case psycopg.Error(sqlstate=str() as code):
            return code
        case DBAPIError(orig=psycopg.Error(sqlstate=str() as code)):
            return code
        case _:
            return None


def python_phase_error(phase: TxPhase, exc: BaseException, *, connection_lost: bool) -> TxPhaseError:
    """A failed phase of a Python driver by the product adapters' rule (``kind_of_sqlstate``). Pure."""
    sqlstate = _python_sqlstate(exc)
    return TxPhaseError(
        phase=phase,
        kind=kind_of_sqlstate(sqlstate, connection_lost=connection_lost),
        sqlstate=sqlstate,
        detail=_error_text(exc),
    )


def _connect_error(exc: BaseException) -> TxPhaseError:
    """A failed connect: no connection exists, so every cause is a connection error."""
    return TxPhaseError(phase=TxPhase.CONNECT, kind=TxErrorKind.CONNECTION, sqlstate=None, detail=_error_text(exc))


def python_send_error(error: object) -> TxPhaseError:
    """A failed ``send_in`` / ``rerun_task_in`` of the Python client: a failed statement by its
    SQLSTATE reading, a handle that could not connect as a connection error, every other member of
    the closed error unions as a refusal. Pure."""
    match error:
        case TaskSendInStatementFailed(sql_state=state) | RerunInStatementFailed(sql_state=state):
            match state:
                case ServerSqlState(code=code):
                    return TxPhaseError(TxPhase.SEND_IN, kind_of_sqlstate(code, connection_lost=False), code, repr(error))
                case MalformedSqlState():
                    return TxPhaseError(TxPhase.SEND_IN, TxErrorKind.SQL, None, repr(error))
                case ConnectionLostSqlState():
                    return TxPhaseError(TxPhase.SEND_IN, TxErrorKind.CONNECTION, None, repr(error))
                case NoSqlState():
                    return TxPhaseError(TxPhase.SEND_IN, TxErrorKind.DRIVER, None, repr(error))
        case TaskSendInHandleConnectFailed() | RerunInHandleConnectFailed():
            return TxPhaseError(TxPhase.SEND_IN, TxErrorKind.CONNECTION, None, repr(error))
        case _:
            return TxPhaseError(TxPhase.SEND_IN, TxErrorKind.REFUSED, None, repr(error))


type PythonConnection = psycopg.AsyncConnection[Any] | AsyncConnection
type PythonSend = Callable[[PythonConnection], Awaitable[Result[Any, Any]]]


async def _python_insert(conn: PythonConnection, order: InsertOrder) -> None:
    suffix = ' ON CONFLICT (order_key) DO NOTHING' if order.on_conflict is OnConflict.DO_NOTHING else ''
    match conn:
        case psycopg.AsyncConnection():
            await conn.execute(
                f'INSERT INTO fault_send_in_orders (order_key) VALUES (%s){suffix}',
                (order.order_key,),
            )
        case AsyncConnection():
            await conn.execute(
                text(f'INSERT INTO fault_send_in_orders (order_key) VALUES (:order_key){suffix}'),
                {'order_key': order.order_key},
            )


async def _python_send_and_hold(conn: PythonConnection, send: PythonSend, gate: TxGate) -> str | TxPhaseError:
    """Run the send; on a queued send run the gate's probe: the command id, or the send's error."""
    match await send(conn):
        case Ok(Queued(command_id=command_id)):
            command_text = str(command_id)
        case Ok(other):
            raise CallerStepError(f'send returned {other!r}, not Queued')
        case Err(error):
            return python_send_error(error)
    match gate:
        case Gated(on_open=on_open):
            await asyncio.wait_for(on_open(command_text), timeout=OPEN_TX_PROBE_TIMEOUT_S)
        case Ungated():
            pass
    return command_text


async def _close_caller_connection(close: Awaitable[None]) -> None:
    """Close a caller connection that the fault may have broken. A close error is not part of the
    transaction's outcome: ``_verify_all_opened_backends_gone`` checks at the server that the
    backend left."""
    try:
        await close
    except CALLER_TX_ERRORS:
        return


async def _run_psycopg_tx(conn_url: str, order: OrderInsert, send: PythonSend, gate: TxGate) -> CallerTxOutcome:
    """One caller transaction on one psycopg connection: explicit ``BEGIN`` and ``COMMIT``."""
    try:
        conn = await psycopg.AsyncConnection.connect(conn_url, autocommit=True)
    except CALLER_TX_ERRORS as exc:
        return TxNotOpened(_connect_error(exc))
    try:
        return await _psycopg_tx_on(conn, order, send, gate)
    finally:
        await _close_caller_connection(conn.close())


async def _psycopg_tx_on(
    conn: psycopg.AsyncConnection[Any],
    order: OrderInsert,
    send: PythonSend,
    gate: TxGate,
) -> CallerTxOutcome:
    phase = TxPhase.BEGIN
    try:
        await conn.execute('BEGIN')
        match order:
            case InsertOrder():
                phase = TxPhase.INSERT
                await _python_insert(conn, order)
            case SkipOrder():
                pass
    except CALLER_TX_ERRORS as exc:
        return TxNotOpened(python_phase_error(phase, exc, connection_lost=conn.broken or conn.closed))
    match await _python_send_and_hold(conn, send, gate):
        case TxPhaseError() as error:
            return TxSendNotQueued(error)
        case str() as command_id:
            pass
    try:
        await conn.execute('COMMIT')
    except CALLER_TX_ERRORS as exc:
        lost = conn.broken or conn.closed
        return TxCommitFailed(command_id, python_phase_error(TxPhase.COMMIT, exc, connection_lost=lost))
    return TxCommitted(command_id)


async def _run_sqlalchemy_tx(conn_url: str, order: OrderInsert, send: PythonSend, gate: TxGate) -> CallerTxOutcome:
    """One caller transaction on one SQLAlchemy ``AsyncConnection`` over psycopg (``NullPool``)."""
    engine = create_async_engine(_to_sqlalchemy_psycopg_url(conn_url), poolclass=NullPool)
    try:
        try:
            conn = await engine.connect()
        except CALLER_TX_ERRORS as exc:
            return TxNotOpened(_connect_error(exc))
        try:
            return await _sqlalchemy_tx_on(conn, order, send, gate)
        finally:
            await _close_caller_connection(conn.close())
    finally:
        await _close_caller_connection(engine.dispose())


def _sqlalchemy_lost(exc: BaseException, driver: object) -> bool:
    """Whether SQLAlchemy or its psycopg connection reports the connection gone after ``exc``."""
    invalidated = isinstance(exc, DBAPIError) and exc.connection_invalidated
    match driver:
        case psycopg.AsyncConnection():
            return invalidated or driver.broken or driver.closed
        case _:
            return invalidated


async def _sqlalchemy_tx_on(conn: AsyncConnection, order: OrderInsert, send: PythonSend, gate: TxGate) -> CallerTxOutcome:
    phase = TxPhase.BEGIN
    driver: object = None
    try:
        tx = await conn.begin()
        driver = (await conn.get_raw_connection()).driver_connection
        match order:
            case InsertOrder():
                phase = TxPhase.INSERT
                await _python_insert(conn, order)
            case SkipOrder():
                pass
    except CALLER_TX_ERRORS as exc:
        return TxNotOpened(python_phase_error(phase, exc, connection_lost=_sqlalchemy_lost(exc, driver)))
    match await _python_send_and_hold(conn, send, gate):
        case TxPhaseError() as error:
            return TxSendNotQueued(error)
        case str() as command_id:
            pass
    try:
        await tx.commit()
    except CALLER_TX_ERRORS as exc:
        lost = _sqlalchemy_lost(exc, driver)
        return TxCommitFailed(command_id, python_phase_error(TxPhase.COMMIT, exc, connection_lost=lost))
    return TxCommitted(command_id)


def _python_send_read(read: object) -> CommandRead:
    """A ``command_result_async`` answer of the Python client as a ``CommandRead``."""
    match read:
        case Ok(CommandNotRecorded()):
            return ReadNotRecorded()
        case Ok(CommandPending()):
            return ReadPending()
        case Ok(CommandApplied(TaskEnqueued(handle=handle))):
            return ReadTaskEnqueued(task_id=str(handle.task_id))
        case Ok(CommandApplied(TaskKeyReplayed(handle=handle))):
            return ReadTaskKeyReplayed(task_id=str(handle.task_id))
        case Ok(CommandApplied(RerunEnqueued(new_task_id=new, source_task_id=src, rerun_root_task_id=root))):
            return ReadRerunEnqueued(task_id=str(new), source_task_id=str(src), rerun_root_task_id=str(root))
        case Ok(CommandApplied(RerunKeyReplayed(existing_task_id=existing))):
            return ReadRerunKeyReplayed(task_id=str(existing))
        case Ok(CommandRefused() as refused):
            return ReadRefused(detail=repr(refused))
        case Err(error):
            raise CallerStepError(f'command_result_async failed: {error!r}')
        case other:
            raise CallerStepError(f'command_result_async gave {other!r}')


@dataclass(slots=True)
class PythonPort:
    """The steps of a row on a Python driver, in process. ``tasks`` are the caller app's task
    functions; reads of tasks and results go through the worker's app (``instance.app``)."""

    fault_env: FaultEnv
    driver: PythonDriver
    caller_app: Horsies
    tasks: Mapping[CallerTaskKind, Any]
    rerun_policy: RerunEnqueuePolicy

    def _send_of(self, spec: TxSpec) -> PythonSend:
        match spec:
            case SendInTx(kind=kind, idem_key=idem_key, label=label):
                task = self.tasks[kind]
                return lambda conn: task.with_options(idempotency_key=idem_key).send_in_async(
                    AppTransaction(conn, database=APP_DB_NAME),
                    label=label,
                )
            case RerunInTx(source_task_id=source, idem_key=idem_key):
                command = RerunCommand(source_task_id=UUID(source), good_until=None, idempotency_key=idem_key)
                return lambda conn: self.caller_app.rerun_task_in_async(
                    AppTransaction(conn, database=APP_DB_NAME),
                    command,
                    self.rerun_policy,
                )

    async def run_tx(self, spec: TxSpec, gate: TxGate) -> CallerTxOutcome:
        conn_url = _with_application_name(self.fault_env.producer_proxy_db_url, spec.app_name)
        bound = CTL_GATED_TX_TIMEOUT_S if isinstance(gate, Gated) else CTL_UNGATED_TX_TIMEOUT_S
        match self.driver:
            case 'psycopg':
                runner = _run_psycopg_tx(conn_url, spec.order, self._send_of(spec), gate)
            case 'sqlalchemy':
                runner = _run_sqlalchemy_tx(conn_url, spec.order, self._send_of(spec), gate)
        return await asyncio.wait_for(runner, timeout=bound)

    async def read_command(self, kind: CallerTaskKind, command_id: str) -> CommandRead:
        parsed: Result[Any, Any]
        match kind:
            case CallerTaskKind.L47 | CallerTaskKind.L48_SEND_IN:
                parsed = self.tasks[kind].parse_command_id(command_id)
            case CallerTaskKind.L48_RERUN:
                parsed = self.caller_app.parse_rerun_command_id(command_id)
        match parsed:
            case Ok(typed_id):
                return _python_send_read(await self.caller_app.command_result_async(typed_id))
            case Err():
                return CommandIdNotParsed()

    async def task_ids(self, kind: CallerTaskKind) -> frozenset[str]:
        return frozenset(await list_task_ids_by_name(instance.app, task_name=TASK_NAMES[kind]))

    async def wait_terminal(self, kind: CallerTaskKind, task_id: str) -> TerminalTask:
        detail = await wait_task_detail(instance.app, UUID(task_id), timeout_s=TASK_TERMINAL_TIMEOUT_S)
        return TerminalTask(
            task_id=task_id,
            status=str(detail.task_row.status),
            error_code=detail.task_row.error_code,
            attempt_count=len(detail.attempts),
        )

    async def read_result(self, kind: CallerTaskKind, task_id: str) -> ResultRead:
        match await instance.app.get_result_async(UUID(task_id), wait_ms=RESULT_WAIT_MS):
            case Ok(Succeeded(value=str() as value)):
                return ResultSucceeded(value=value)
            case Ok(Failed(error=error)):
                return ResultFailed(error_code=str(error.code))
            case other:
                return ResultReadFailed(detail=repr(other))

    async def keyed_send(self, kind: KeyedSendKind, idem_key: str, label: str) -> str:
        match kind:
            case CallerTaskKind.L47:
                worker_task = instance.fault_l47_send_in_echo
            case CallerTaskKind.L48_SEND_IN:
                worker_task = instance.fault_l48_send_in_echo
        match await worker_task.with_options(idempotency_key=idem_key).send_async(label=label):
            case Ok(handle):
                return str(handle.task_id)
            case Err(error):
                raise CallerStepError(f'keyed send of {idem_key} failed: {error!r}')

    async def send_rerun_source(self, run_id: str, case_id: str, label: str) -> str:
        sent = await self.tasks[CallerTaskKind.L48_RERUN].send_async(run_id=run_id, case_id=case_id, label=label)
        if not is_ok(sent):
            raise CallerStepError(f'rerun source {case_id} send failed: {sent!r}')
        return str(sent.ok_value.task_id)

    def register_keyed_task(self, kind: KeyedSendKind, idem_key: str, label: str, task_id: str) -> None:
        async def replay_probe() -> str:
            return await self.keyed_send(kind, idem_key, label)

        self.fault_env.register_keyed_send(idem_key, [task_id], replay_probe=replay_probe)


async def _build_python_port(fault_env: FaultEnv, driver: PythonDriver, cell: Cell) -> PythonPort:
    """Start the worker and build the caller app with ``app_databases`` and the cell's tasks."""
    await fault_env.start_worker_ready()
    cfg = build_app_config(
        db_url=fault_env.direct_db_url,
        session_db_url=fault_env.direct_db_url,
        app_databases={APP_DB_NAME: SameAsHorsiesDatabase()},
        retain_rerun_input_default=cell is Cell.L48_RERUN_IN,
    )
    caller_app = Horsies(cfg)
    schema = await caller_app.install_schema_async()
    if not is_ok(schema):
        # The schema error is the cause that the row reports; a close error after it adds nothing.
        try:
            await caller_app.get_broker().close_async()
        except _OPERATIONAL_ERRORS:
            pass
        raise RuntimeError(f'Failed to initialize caller app broker handle: {schema!r}')

    @caller_app.task(name=TASK_NAMES[CallerTaskKind.L47])
    def l47_task(*, label: str) -> Result[str, TaskError]:
        return Ok(f'l47_ok:{label}')

    @caller_app.task(name=TASK_NAMES[CallerTaskKind.L48_SEND_IN])
    def l48_send_task(*, label: str) -> Result[str, TaskError]:
        return Ok(f'l48_send_in_ok:{label}')

    @caller_app.task(name=TASK_NAMES[CallerTaskKind.L48_RERUN])
    def l48_source_task(*, run_id: str, case_id: str, label: str) -> Result[str, TaskError]:
        return Err(TaskError(code=RERUN_SEED_ERROR_CODE, message=f'stub:{run_id}:{case_id}:{label}'))

    return PythonPort(
        fault_env=fault_env,
        driver=driver,
        caller_app=caller_app,
        tasks={
            CallerTaskKind.L47: l47_task,
            CallerTaskKind.L48_SEND_IN: l48_send_task,
            CallerTaskKind.L48_RERUN: l48_source_task,
        },
        rerun_policy=RerunEnqueuePolicy(
            retention=timedelta(days=RERUN_RETENTION_DAYS),
            retain_rerun_input=True,
            reservation_window=timedelta(hours=RERUN_RESERVATION_HOURS),
        ),
    )


async def _run_python_row(fault_env: FaultEnv, *, row_id: str, cell: Cell, driver: PythonDriver) -> None:
    started = time.monotonic()
    ctx = RowContext(
        fault_env=fault_env,
        row_id=row_id,
        run_id=fault_env.new_run_id(f'{row_id.split("-")[0].lower()}_{driver[:3]}'),
        db_url=fault_env.direct_db_url,
    )
    run = CellRun()
    setup_error: str | None = None
    port: PythonPort | None = None
    try:
        try:
            port = await _build_python_port(fault_env, driver, cell)
        except _OPERATIONAL_ERRORS as exc:
            setup_error = _error_text(exc)
        if port is not None:
            await _run_cell_steps(cell, port, ctx, run)
    finally:
        await asyncio.to_thread(_restore_producer_proxy_checked, fault_env, ctx.cleanup_errors, label=f'{row_id} finally')
        await _verify_all_opened_backends_gone(ctx)
        if port is not None:
            try:
                await port.caller_app.get_broker().close_async()
            except _OPERATIONAL_ERRORS as exc:
                ctx.cleanup_errors.append(f'{row_id} close caller_app: {_error_text(exc)}')
    record = _build_record(
        cell, run, ctx, who=f'Python ({driver})', driver=driver, client='python',
        setup_error=setup_error, started=started,
    )
    await fault_env.verify_and_record(
        record,
        expected_task_ids=sorted(set(ctx.tracked_task_ids)),
        final_exit_expectation=ExitExpectation.CLEAN_STOP,
    )
    if ctx.cleanup_errors:
        pytest.fail(f'{row_id} cleanup errors beside verdict {record.verdict.value}: {ctx.cleanup_errors}')


# --------------------------------------------------------------------------- #
# Client port: Rust and TypeScript through the client ctl
# --------------------------------------------------------------------------- #


async def run_gated_ctl_tx(
    *,
    launch: Callable[[], Coroutine[Any, Any, object]],
    read_marker: Callable[[], object | None],
    release_gate: Callable[[], None],
    on_open: OnOpen,
    open_timeout_s: float,
    probe_timeout_s: float,
    drain_timeout_s: float,
    poll_s: float,
) -> CallerTxOutcome:
    """Run a gated ctl transaction: wait for its ready marker, run ``on_open`` while the transaction
    is open, release the commit gate, and parse the ctl's outcome.

    A ctl that ends before its marker returns its outcome, which must be ``TxNotOpened`` or
    ``TxSendNotQueued``. Raises ``TimeoutError`` when no marker appears within ``open_timeout_s`` or
    ``on_open`` runs past ``probe_timeout_s``, ``CtlReplyMalformed`` for a reply out of protocol,
    and what ``launch`` or ``on_open`` raise. On every raise the gate is released and the ctl is
    awaited for at most ``drain_timeout_s``, then cancelled.
    """
    tx_task: asyncio.Task[object] = asyncio.create_task(launch())
    try:
        marker = await _await_marker(tx_task, read_marker, open_timeout_s=open_timeout_s, poll_s=poll_s)
        match marker:
            case str() as command_id:
                await asyncio.wait_for(on_open(command_id), timeout=probe_timeout_s)
            case TxNotOpened() | TxSendNotQueued() as ended:
                return ended
    except BaseException:
        release_gate()
        await _drain_ctl(tx_task, drain_timeout_s=drain_timeout_s)
        raise
    release_gate()
    return parse_tx_outcome(await tx_task)


async def _await_marker(
    tx_task: asyncio.Task[object],
    read_marker: Callable[[], object | None],
    *,
    open_timeout_s: float,
    poll_s: float,
) -> str | TxNotOpened | TxSendNotQueued:
    """The command id of the ready marker, or the outcome of a ctl that ended without one."""
    deadline = time.monotonic() + open_timeout_s
    while time.monotonic() < deadline:
        marker = read_marker()
        if marker is not None:
            return parse_open_marker(marker)
        if tx_task.done():
            match parse_tx_outcome(tx_task.result()):
                case TxNotOpened() | TxSendNotQueued() as ended:
                    return ended
                case other:
                    raise CtlReplyMalformed(f'ctl ended with {other!r} before its ready marker')
        await asyncio.sleep(poll_s)
    raise TimeoutError(f'ready marker did not appear within {open_timeout_s}s')


async def _drain_ctl(tx_task: asyncio.Task[object], *, drain_timeout_s: float) -> None:
    """Await an abandoned ctl for at most ``drain_timeout_s``, then cancel it; its result is not used."""
    if not tx_task.done():
        _ = await asyncio.wait([tx_task], timeout=drain_timeout_s)
    if not tx_task.done():
        tx_task.cancel()
    _ = await asyncio.gather(tx_task, return_exceptions=True)


def _order_args(order: OrderInsert) -> list[str]:
    match order:
        case SkipOrder():
            return ['-', OnConflict.FAIL.value]
        case InsertOrder(order_key=key, on_conflict=on_conflict):
            return [key, on_conflict.value]


@dataclass(slots=True)
class ClientPort:
    """The steps of a row on a Rust or TypeScript driver, through the client ``ctl``."""

    fault_env: FaultEnv
    spec: ClientSpec
    driver: ClientDriver
    run_id: str

    async def _ctl(self, args: list[str], *, timeout_s: float = CTL_READ_TIMEOUT_S, exec_env: Mapping[str, str] | None = None) -> object:
        reply: object = await _ctl_json(self.fault_env, self.spec, args, timeout_s=timeout_s, exec_env=exec_env)
        return reply

    def _tx_args(self, spec: TxSpec, gate_args: list[str]) -> list[str]:
        db_url = _derive_client_db_url(self.fault_env.producer_proxy_db_url, self.spec.db_name, spec.app_name)
        match spec:
            case SendInTx(app_name=app_name, kind=kind, order=order, idem_key=idem_key, label=label):
                return [
                    'send-in-tx', self.driver, db_url, app_name, kind.value, *_order_args(order),
                    idem_key, label, self.run_id, *gate_args,
                ]
            case RerunInTx(app_name=app_name, source_task_id=source, order=order, idem_key=idem_key):
                return [
                    'rerun-in-tx', self.driver, db_url, app_name, source, *_order_args(order),
                    idem_key, self.run_id, *gate_args,
                ]

    async def run_tx(self, spec: TxSpec, gate: TxGate) -> CallerTxOutcome:
        match gate:
            case Ungated():
                reply = await self._ctl(self._tx_args(spec, ['-', '-', '-']), timeout_s=CTL_UNGATED_TX_TIMEOUT_S)
                return parse_tx_outcome(reply)
            case Gated(marker=marker, on_open=on_open):
                marker_file, gate_file = f'{marker}_open.json', f'{marker}_commit_go'
                args = self._tx_args(spec, [marker_file, gate_file, str(TX_COMMIT_GATE_WAIT_S)])
                return await run_gated_ctl_tx(
                    launch=lambda: self._ctl(args, timeout_s=CTL_GATED_TX_TIMEOUT_S),
                    read_marker=lambda: self.fault_env.read_marker_if_exists(self.run_id, marker_file),
                    release_gate=lambda: self.fault_env.write_gate(self.run_id, gate_file),
                    on_open=on_open,
                    open_timeout_s=TX_OPEN_TIMEOUT_S,
                    probe_timeout_s=OPEN_TX_PROBE_TIMEOUT_S,
                    drain_timeout_s=CTL_TX_DRAIN_TIMEOUT_S,
                    poll_s=MARKER_POLL_S,
                )

    async def read_command(self, kind: CallerTaskKind, command_id: str) -> CommandRead:
        return parse_command_read(await self._ctl(['command-result', kind.value, command_id]))

    async def task_ids(self, kind: CallerTaskKind) -> frozenset[str]:
        return parse_task_ids(await self._ctl(['list-task-ids', TASK_NAMES[kind]]))

    async def wait_terminal(self, kind: CallerTaskKind, task_id: str) -> TerminalTask:
        reply = await self._ctl(
            ['wait-tasks', str(TASK_TERMINAL_TIMEOUT_S), task_id],
            timeout_s=TASK_TERMINAL_TIMEOUT_S + CTL_WAIT_TASKS_OVERHEAD_S,
        )
        return parse_terminal_task(reply, task_id=task_id)

    async def read_result(self, kind: CallerTaskKind, task_id: str) -> ResultRead:
        return parse_result_read(await self._ctl(['task-result', kind.value, task_id, str(RESULT_WAIT_MS)]))

    async def keyed_send(self, kind: KeyedSendKind, idem_key: str, label: str) -> str:
        return parse_task_id(await self._ctl(['send-echo-keyed', kind.value, idem_key, label]), reply='send-echo-keyed')

    async def send_rerun_source(self, run_id: str, case_id: str, label: str) -> str:
        reply = await self._ctl(
            ['send-l48-rerun-source', run_id, case_id, label],
            exec_env={'FAULT_RETAIN_RERUN_INPUT': '1'},
        )
        return parse_task_id(reply, reply='send-l48-rerun-source')

    def register_keyed_task(self, kind: KeyedSendKind, idem_key: str, label: str, task_id: str) -> None:
        """The client rows check the key replay inline (``keyed_send``) and register no shared
        invariant probe."""


async def _run_client_row(
    fault_env: FaultEnv,
    *,
    row_id: str,
    cell: Cell,
    client: L37Client,
    driver: ClientDriver,
) -> None:
    started = time.monotonic()
    spec = _build_client_spec(fault_env, client)
    who = f'{spec.display_name} ({driver})'
    labels = _cell_labels(cell, who)
    if not _prepare_client_environment(
        fault_env,
        spec,
        row_id=row_id,
        fault_label=labels.fault,
        invariant_label=labels.invariant,
        precondition_label=labels.precondition,
        started=started,
    ):
        return
    ctx = RowContext(
        fault_env=fault_env,
        row_id=row_id,
        run_id=fault_env.new_run_id(f'{row_id.split("-")[0].lower()}_{client.value[:2]}_{driver[:3]}'),
        db_url=spec.direct_db_url,
    )
    run = CellRun()
    setup_error: str | None = None
    active_exc: BaseException | None = None
    try:
        try:
            await _start_client_worker_ready(fault_env, spec, expected_task_ids=ctx.tracked_task_ids)
        except _OPERATIONAL_ERRORS as exc:
            setup_error = _error_text(exc)
        if setup_error is None:
            await _run_cell_steps(cell, ClientPort(fault_env, spec, driver, ctx.run_id), ctx, run)
    except BaseException as exc:
        active_exc = exc
        raise
    finally:
        await asyncio.to_thread(_restore_producer_proxy_checked, fault_env, ctx.cleanup_errors, label=f'{row_id} finally')
        await _verify_all_opened_backends_gone(ctx)
        if active_exc is not None:
            _stop_client_after_raise(fault_env, spec, active_exc)
    record = _build_record(
        cell, run, ctx, who=who, driver=driver, client=client.value,
        setup_error=setup_error, started=started,
    )
    try:
        await _finalize_client_row(fault_env, spec, record=record, expected_task_ids=sorted(set(ctx.tracked_task_ids)))
    finally:
        _stop_client_helper(fault_env, spec, active_exc=active_exc)
    if ctx.cleanup_errors:
        pytest.fail(f'{row_id} cleanup errors beside verdict {record.verdict.value}: {ctx.cleanup_errors}')


def _stop_client_after_raise(fault_env: FaultEnv, spec: ClientSpec, active_exc: BaseException) -> None:
    """Stop the client worker and helper while a raise unwinds; their errors do not replace it."""
    try:
        fault_env.docker.ensure_stopped(spec.worker_service)
    except _OPERATIONAL_ERRORS:
        pass
    _stop_client_helper(fault_env, spec, active_exc=active_exc)


# --------------------------------------------------------------------------- #
# Rows
# --------------------------------------------------------------------------- #


@pytest.mark.fault_row('L47-python-psycopg')
@pytest.mark.asyncio(loop_scope='session')
async def test_l47_python_psycopg(fault_env: FaultEnv) -> None:
    """Fault Row L47-python-psycopg (``send-in/conn-lost-before-commit``)."""
    await _run_python_row(fault_env, row_id='L47-python-psycopg', cell=Cell.L47, driver='psycopg')


@pytest.mark.fault_row('L47-python-sqlalchemy')
@pytest.mark.asyncio(loop_scope='session')
async def test_l47_python_sqlalchemy(fault_env: FaultEnv) -> None:
    """Fault Row L47-python-sqlalchemy (``send-in/conn-lost-before-commit``)."""
    await _run_python_row(fault_env, row_id='L47-python-sqlalchemy', cell=Cell.L47, driver='sqlalchemy')


@pytest.mark.fault_row('L48-send-in-python-psycopg')
@pytest.mark.asyncio(loop_scope='session')
async def test_l48_send_in_python_psycopg(fault_env: FaultEnv) -> None:
    """Fault Row L48-send-in-python-psycopg (``send-in/lost-commit-reply``)."""
    await _run_python_row(fault_env, row_id='L48-send-in-python-psycopg', cell=Cell.L48_SEND_IN, driver='psycopg')


@pytest.mark.fault_row('L48-send-in-python-sqlalchemy')
@pytest.mark.asyncio(loop_scope='session')
async def test_l48_send_in_python_sqlalchemy(fault_env: FaultEnv) -> None:
    """Fault Row L48-send-in-python-sqlalchemy (``send-in/lost-commit-reply``)."""
    await _run_python_row(
        fault_env, row_id='L48-send-in-python-sqlalchemy', cell=Cell.L48_SEND_IN, driver='sqlalchemy',
    )


@pytest.mark.fault_row('L48-rerun-in-python-psycopg')
@pytest.mark.asyncio(loop_scope='session')
async def test_l48_rerun_in_python_psycopg(fault_env: FaultEnv) -> None:
    """Fault Row L48-rerun-in-python-psycopg (``rerun-in-caller-tx/lost-commit-reply``)."""
    await _run_python_row(fault_env, row_id='L48-rerun-in-python-psycopg', cell=Cell.L48_RERUN_IN, driver='psycopg')


@pytest.mark.fault_row('L48-rerun-in-python-sqlalchemy')
@pytest.mark.asyncio(loop_scope='session')
async def test_l48_rerun_in_python_sqlalchemy(fault_env: FaultEnv) -> None:
    """Fault Row L48-rerun-in-python-sqlalchemy (``rerun-in-caller-tx/lost-commit-reply``)."""
    await _run_python_row(
        fault_env, row_id='L48-rerun-in-python-sqlalchemy', cell=Cell.L48_RERUN_IN, driver='sqlalchemy',
    )


@pytest.mark.fault_row('L47-rust-sqlx')
@pytest.mark.asyncio(loop_scope='session')
async def test_l47_rust_sqlx(fault_env: FaultEnv) -> None:
    """Fault Row L47-rust-sqlx (``send-in/conn-lost-before-commit``)."""
    await _run_client_row(fault_env, row_id='L47-rust-sqlx', cell=Cell.L47, client=L37Client.RUST, driver='sqlx')


@pytest.mark.fault_row('L47-rust-tokio-postgres')
@pytest.mark.asyncio(loop_scope='session')
async def test_l47_rust_tokio_postgres(fault_env: FaultEnv) -> None:
    """Fault Row L47-rust-tokio-postgres (``send-in/conn-lost-before-commit``)."""
    await _run_client_row(
        fault_env, row_id='L47-rust-tokio-postgres', cell=Cell.L47, client=L37Client.RUST, driver='tokio-postgres',
    )


@pytest.mark.fault_row('L47-ts-pg')
@pytest.mark.asyncio(loop_scope='session')
async def test_l47_ts_pg(fault_env: FaultEnv) -> None:
    """Fault Row L47-ts-pg (``send-in/conn-lost-before-commit``)."""
    await _run_client_row(fault_env, row_id='L47-ts-pg', cell=Cell.L47, client=L37Client.TYPESCRIPT, driver='pg')


@pytest.mark.fault_row('L47-ts-postgres-js')
@pytest.mark.asyncio(loop_scope='session')
async def test_l47_ts_postgres_js(fault_env: FaultEnv) -> None:
    """Fault Row L47-ts-postgres-js (``send-in/conn-lost-before-commit``)."""
    await _run_client_row(
        fault_env, row_id='L47-ts-postgres-js', cell=Cell.L47, client=L37Client.TYPESCRIPT, driver='postgres-js',
    )


@pytest.mark.fault_row('L48-send-in-rust-sqlx')
@pytest.mark.asyncio(loop_scope='session')
async def test_l48_send_in_rust_sqlx(fault_env: FaultEnv) -> None:
    """Fault Row L48-send-in-rust-sqlx (``send-in/lost-commit-reply``)."""
    await _run_client_row(
        fault_env, row_id='L48-send-in-rust-sqlx', cell=Cell.L48_SEND_IN, client=L37Client.RUST, driver='sqlx',
    )


@pytest.mark.fault_row('L48-send-in-rust-tokio-postgres')
@pytest.mark.asyncio(loop_scope='session')
async def test_l48_send_in_rust_tokio_postgres(fault_env: FaultEnv) -> None:
    """Fault Row L48-send-in-rust-tokio-postgres (``send-in/lost-commit-reply``)."""
    await _run_client_row(
        fault_env,
        row_id='L48-send-in-rust-tokio-postgres',
        cell=Cell.L48_SEND_IN,
        client=L37Client.RUST,
        driver='tokio-postgres',
    )


@pytest.mark.fault_row('L48-send-in-ts-pg')
@pytest.mark.asyncio(loop_scope='session')
async def test_l48_send_in_ts_pg(fault_env: FaultEnv) -> None:
    """Fault Row L48-send-in-ts-pg (``send-in/lost-commit-reply``)."""
    await _run_client_row(
        fault_env, row_id='L48-send-in-ts-pg', cell=Cell.L48_SEND_IN, client=L37Client.TYPESCRIPT, driver='pg',
    )


@pytest.mark.fault_row('L48-send-in-ts-postgres-js')
@pytest.mark.asyncio(loop_scope='session')
async def test_l48_send_in_ts_postgres_js(fault_env: FaultEnv) -> None:
    """Fault Row L48-send-in-ts-postgres-js (``send-in/lost-commit-reply``)."""
    await _run_client_row(
        fault_env,
        row_id='L48-send-in-ts-postgres-js',
        cell=Cell.L48_SEND_IN,
        client=L37Client.TYPESCRIPT,
        driver='postgres-js',
    )


@pytest.mark.fault_row('L48-rerun-in-rust-sqlx')
@pytest.mark.asyncio(loop_scope='session')
async def test_l48_rerun_in_rust_sqlx(fault_env: FaultEnv) -> None:
    """Fault Row L48-rerun-in-rust-sqlx (``rerun-in-caller-tx/lost-commit-reply``)."""
    await _run_client_row(
        fault_env, row_id='L48-rerun-in-rust-sqlx', cell=Cell.L48_RERUN_IN, client=L37Client.RUST, driver='sqlx',
    )


@pytest.mark.fault_row('L48-rerun-in-rust-tokio-postgres')
@pytest.mark.asyncio(loop_scope='session')
async def test_l48_rerun_in_rust_tokio_postgres(fault_env: FaultEnv) -> None:
    """Fault Row L48-rerun-in-rust-tokio-postgres (``rerun-in-caller-tx/lost-commit-reply``)."""
    await _run_client_row(
        fault_env,
        row_id='L48-rerun-in-rust-tokio-postgres',
        cell=Cell.L48_RERUN_IN,
        client=L37Client.RUST,
        driver='tokio-postgres',
    )


@pytest.mark.fault_row('L48-rerun-in-ts-pg')
@pytest.mark.asyncio(loop_scope='session')
async def test_l48_rerun_in_ts_pg(fault_env: FaultEnv) -> None:
    """Fault Row L48-rerun-in-ts-pg (``rerun-in-caller-tx/lost-commit-reply``)."""
    await _run_client_row(
        fault_env, row_id='L48-rerun-in-ts-pg', cell=Cell.L48_RERUN_IN, client=L37Client.TYPESCRIPT, driver='pg',
    )


@pytest.mark.fault_row('L48-rerun-in-ts-postgres-js')
@pytest.mark.asyncio(loop_scope='session')
async def test_l48_rerun_in_ts_postgres_js(fault_env: FaultEnv) -> None:
    """Fault Row L48-rerun-in-ts-postgres-js (``rerun-in-caller-tx/lost-commit-reply``)."""
    await _run_client_row(
        fault_env,
        row_id='L48-rerun-in-ts-postgres-js',
        cell=Cell.L48_RERUN_IN,
        client=L37Client.TYPESCRIPT,
        driver='postgres-js',
    )
