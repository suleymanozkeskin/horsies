"""Unit tests of the caller-transaction outcomes, ctl reply parsers and step helpers of the L47/L48 rows."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Callable
from dataclasses import dataclass, field
from types import SimpleNamespace
from typing import Any, cast

import psycopg
import pytest
from sqlalchemy.exc import OperationalError as SAOperationalError

from faults.tier1.harness.caller_tx import (
    BackendRow,
    CallerTxOutcome,
    CommandIdNotParsed,
    CtlReplyMalformed,
    OpenBackendProof,
    ReadNotRecorded,
    ReadPending,
    ReadRefused,
    ReadRerunEnqueued,
    ReadRerunKeyReplayed,
    ReadTaskEnqueued,
    ReadTaskKeyReplayed,
    ResultFailed,
    ResultReadFailed,
    ResultSucceeded,
    TerminalTask,
    TxCommitFailed,
    TxCommitted,
    TxErrorKind,
    TxGateNotReleased,
    TxNotOpened,
    TxPhase,
    TxPhaseError,
    TxSendNotQueued,
    decide_open_backend,
    gated_step_facts,
    is_operational,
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


def _error(kind: TxErrorKind, phase: TxPhase = TxPhase.COMMIT) -> TxPhaseError:
    return TxPhaseError(phase=phase, kind=kind, sqlstate=None, detail='detail')


# --------------------------------------------------------------------------- #
# Error kinds and step facts
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize(
    ('sqlstate', 'connection_lost', 'expected'),
    [
        ('08006', False, TxErrorKind.CONNECTION),
        ('08003', True, TxErrorKind.CONNECTION),
        ('23505', False, TxErrorKind.SQL),
        ('23505', True, TxErrorKind.SQL),
        ('57P01', False, TxErrorKind.CONNECTION),
        ('57P03', False, TxErrorKind.CONNECTION),
        ('57014', False, TxErrorKind.SQL),
        (None, True, TxErrorKind.CONNECTION),
        (None, False, TxErrorKind.DRIVER),
    ],
)
def test_kind_of_sqlstate(sqlstate: str | None, connection_lost: bool, expected: TxErrorKind) -> None:
    assert kind_of_sqlstate(sqlstate, connection_lost=connection_lost) is expected


def test_operational_kinds_are_connection_and_driver() -> None:
    assert {kind for kind in TxErrorKind if is_operational(kind)} == {TxErrorKind.CONNECTION, TxErrorKind.DRIVER}


@pytest.mark.parametrize('kind', [TxErrorKind.CONNECTION, TxErrorKind.DRIVER])
@pytest.mark.parametrize('variant', [TxNotOpened, TxSendNotQueued])
def test_ungated_operational_failure_before_commit_is_operational(
    kind: TxErrorKind,
    variant: type[TxNotOpened] | type[TxSendNotQueued],
) -> None:
    facts = ungated_step_facts(variant(_error(kind, TxPhase.SEND_IN)))
    assert facts.operational_error is not None and facts.product_error is None
    assert (facts.queued, facts.committed, facts.command_id) == (False, False, None)


@pytest.mark.parametrize('kind', [TxErrorKind.SQL, TxErrorKind.REFUSED])
@pytest.mark.parametrize('variant', [TxNotOpened, TxSendNotQueued])
def test_ungated_product_failure_before_commit_is_a_product_fact(
    kind: TxErrorKind,
    variant: type[TxNotOpened] | type[TxSendNotQueued],
) -> None:
    facts = ungated_step_facts(variant(_error(kind, TxPhase.SEND_IN)))
    assert facts.operational_error is None and facts.product_error is not None
    assert (facts.queued, facts.committed) == (False, False)


def test_ungated_committed_and_commit_failures() -> None:
    committed = ungated_step_facts(TxCommitted('c1'))
    assert (committed.queued, committed.committed, committed.command_id) == (True, True, 'c1')
    assert committed.operational_error is None and committed.product_error is None

    lost = ungated_step_facts(TxCommitFailed('c2', _error(TxErrorKind.CONNECTION)))
    assert (lost.queued, lost.committed, lost.command_id) == (True, False, 'c2')
    assert lost.operational_error is not None and lost.product_error is None

    refused = ungated_step_facts(TxCommitFailed('c3', _error(TxErrorKind.SQL)))
    assert (refused.queued, refused.committed) == (True, False)
    assert refused.operational_error is None and refused.product_error is not None

    gate = ungated_step_facts(TxGateNotReleased('c4'))
    assert gate.operational_error is not None and not gate.committed


def test_gated_step_facts_per_outcome() -> None:
    not_opened = gated_step_facts(TxNotOpened(_error(TxErrorKind.CONNECTION, TxPhase.CONNECT)))
    assert not not_opened.queued and not_opened.step_error is not None

    not_queued = gated_step_facts(TxSendNotQueued(_error(TxErrorKind.REFUSED, TxPhase.SEND_IN)))
    assert not not_queued.queued and not_queued.step_error is None and not_queued.send_error is not None

    gate = gated_step_facts(TxGateNotReleased('c1'))
    assert gate.queued and gate.step_error is not None

    committed = gated_step_facts(TxCommitted('c2'))
    assert committed.queued and not committed.commit_connection_error and committed.step_error is None

    lost = gated_step_facts(TxCommitFailed('c3', _error(TxErrorKind.CONNECTION)))
    assert lost.queued and lost.commit_connection_error and lost.commit_error is not None

    for kind in (TxErrorKind.SQL, TxErrorKind.DRIVER, TxErrorKind.REFUSED):
        other = gated_step_facts(TxCommitFailed('c4', _error(kind)))
        assert not other.commit_connection_error, kind


# --------------------------------------------------------------------------- #
# Open-backend proof
# --------------------------------------------------------------------------- #

_PROXY = frozenset({'172.20.0.3'})
_OPEN = 'idle in transaction'


@pytest.mark.parametrize(
    ('rows', 'proxy', 'expected'),
    [
        ((), _PROXY, OpenBackendProof.NO_BACKEND),
        ((BackendRow(_OPEN, '172.20.0.3'), BackendRow(_OPEN, '172.20.0.3')), _PROXY, OpenBackendProof.MANY_BACKENDS),
        ((BackendRow('active', '172.20.0.3'),), _PROXY, OpenBackendProof.NOT_IDLE_IN_TRANSACTION),
        ((BackendRow('idle', '172.20.0.3'),), _PROXY, OpenBackendProof.NOT_IDLE_IN_TRANSACTION),
        ((BackendRow(None, '172.20.0.3'),), _PROXY, OpenBackendProof.NOT_IDLE_IN_TRANSACTION),
        ((BackendRow(_OPEN, '172.20.0.3'),), frozenset[str](), OpenBackendProof.PROXY_ADDRESS_UNKNOWN),
        ((BackendRow(_OPEN, '172.20.0.9'),), _PROXY, OpenBackendProof.NOT_THROUGH_PROXY),
        ((BackendRow(_OPEN, None),), _PROXY, OpenBackendProof.NOT_THROUGH_PROXY),
        ((BackendRow(_OPEN, '172.20.0.3'),), _PROXY, OpenBackendProof.PROVEN),
    ],
)
def test_decide_open_backend(rows: tuple[BackendRow, ...], proxy: frozenset[str], expected: OpenBackendProof) -> None:
    assert decide_open_backend(rows, proxy) is expected


# --------------------------------------------------------------------------- #
# ctl reply parsers
# --------------------------------------------------------------------------- #

_ERR = {'phase': 'commit', 'kind': 'connection', 'sqlstate': None, 'detail': 'reset'}


@pytest.mark.parametrize(
    ('payload', 'expected'),
    [
        ({'outcome': 'committed', 'command_id': 'c1'}, TxCommitted('c1')),
        ({'outcome': 'gate_not_released', 'command_id': 'c2'}, TxGateNotReleased('c2')),
        (
            {'outcome': 'commit_failed', 'command_id': 'c3', 'error': _ERR},
            TxCommitFailed('c3', TxPhaseError(TxPhase.COMMIT, TxErrorKind.CONNECTION, None, 'reset')),
        ),
        (
            {'outcome': 'not_opened', 'error': {**_ERR, 'phase': 'insert', 'kind': 'sql', 'sqlstate': '23505'}},
            TxNotOpened(TxPhaseError(TxPhase.INSERT, TxErrorKind.SQL, '23505', 'reset')),
        ),
        (
            {'outcome': 'send_not_queued', 'error': {**_ERR, 'phase': 'send_in', 'kind': 'refused'}},
            TxSendNotQueued(TxPhaseError(TxPhase.SEND_IN, TxErrorKind.REFUSED, None, 'reset')),
        ),
    ],
)
def test_parse_tx_outcome(payload: dict[str, Any], expected: CallerTxOutcome) -> None:
    assert parse_tx_outcome(payload) == expected


@pytest.mark.parametrize(
    'payload',
    [
        ['committed'],
        {'outcome': 'rolled_back', 'command_id': 'c1'},
        {'command_id': 'c1'},
        {'outcome': 'committed'},
        {'outcome': 'committed', 'command_id': 7},
        {'outcome': 'commit_failed', 'command_id': 'c1'},
        {'outcome': 'commit_failed', 'command_id': 'c1', 'error': {**_ERR, 'kind': 'lost'}},
        {'outcome': 'commit_failed', 'command_id': 'c1', 'error': {**_ERR, 'phase': 'prepare'}},
        {'outcome': 'commit_failed', 'command_id': 'c1', 'error': {**_ERR, 'sqlstate': 8006}},
        {'outcome': 'commit_failed', 'command_id': 'c1', 'error': {k: v for k, v in _ERR.items() if k != 'sqlstate'}},
    ],
)
def test_parse_tx_outcome_refuses_a_reply_out_of_protocol(payload: object) -> None:
    with pytest.raises(CtlReplyMalformed):
        parse_tx_outcome(payload)


def test_parse_open_marker() -> None:
    assert parse_open_marker({'command_id': 'c1'}) == 'c1'
    with pytest.raises(CtlReplyMalformed):
        parse_open_marker({'queued': True})


@pytest.mark.parametrize(
    ('payload', 'expected'),
    [
        ({'kind': 'not_parsed'}, CommandIdNotParsed()),
        ({'kind': 'not_recorded'}, ReadNotRecorded()),
        ({'kind': 'pending'}, ReadPending()),
        ({'kind': 'task_enqueued', 'task_id': 't1'}, ReadTaskEnqueued('t1')),
        ({'kind': 'task_key_replayed', 'task_id': 't1'}, ReadTaskKeyReplayed('t1')),
        (
            {'kind': 'rerun_enqueued', 'task_id': 't2', 'source_task_id': 's', 'rerun_root_task_id': 'r'},
            ReadRerunEnqueued('t2', 's', 'r'),
        ),
        ({'kind': 'rerun_key_replayed', 'task_id': 't2'}, ReadRerunKeyReplayed('t2')),
        ({'kind': 'refused', 'detail': 'KeyConflict'}, ReadRefused('KeyConflict')),
    ],
)
def test_parse_command_read(payload: dict[str, Any], expected: object) -> None:
    assert parse_command_read(payload) == expected


@pytest.mark.parametrize(
    'payload',
    [
        {'kind': 'enqueued', 'task_id': 't1'},
        {'kind': 'task_enqueued'},
        {'kind': 'rerun_enqueued', 'task_id': 't2', 'source_task_id': 's'},
        {'parsed': True},
        'not_recorded',
    ],
)
def test_parse_command_read_refuses_a_reply_out_of_protocol(payload: object) -> None:
    with pytest.raises(CtlReplyMalformed):
        parse_command_read(payload)


def test_parse_task_ids() -> None:
    assert parse_task_ids({'task_ids': ['a', 'b']}) == frozenset({'a', 'b'})
    assert parse_task_ids({'task_ids': []}) == frozenset()
    for payload in ({}, {'task_ids': None}, {'task_ids': ['a', 1]}, {'task_ids': ['a', 'a']}, []):
        with pytest.raises(CtlReplyMalformed):
            parse_task_ids(payload)


def test_parse_task_id() -> None:
    assert parse_task_id({'task_id': 't1'}, reply='send') == 't1'
    for payload in ({}, {'task_id': None}, ['t1']):
        with pytest.raises(CtlReplyMalformed):
            parse_task_id(payload, reply='send')


def test_parse_terminal_task() -> None:
    detail = {'task_id': 't1', 'status': 'FAILED', 'error_code': 'L48_SEED_FAILURE', 'attempts': [{}, {}]}
    assert parse_terminal_task([detail], task_id='t1') == TerminalTask('t1', 'FAILED', 'L48_SEED_FAILURE', 2)
    assert parse_terminal_task([{**detail, 'error_code': None}], task_id='t1').error_code is None
    for payload in (
        [],
        [detail, detail],
        [{**detail, 'task_id': 't2'}],
        [{**detail, 'attempts': None}],
        [{k: v for k, v in detail.items() if k != 'error_code'}],
        {'task_id': 't1'},
    ):
        with pytest.raises(CtlReplyMalformed):
            parse_terminal_task(payload, task_id='t1')


def test_parse_result_read() -> None:
    assert parse_result_read({'kind': 'succeeded', 'value': 'v'}) == ResultSucceeded('v')
    assert parse_result_read({'kind': 'failed', 'error_code': 'E'}) == ResultFailed('E')
    assert parse_result_read({'kind': 'read_error', 'detail': 'd'}) == ResultReadFailed('d')
    for payload in ({'kind': 'succeeded'}, {'kind': 'ok', 'value': 'v'}, {'ok': True}):
        with pytest.raises(CtlReplyMalformed):
            parse_result_read(payload)


# --------------------------------------------------------------------------- #
# The client ctl runner (`_ctl_json`) and the gated transaction
# --------------------------------------------------------------------------- #


def _client_spec() -> Any:
    from faults.tier1.harness.verdicts import L37Client
    from faults.tier1.tests.test_l37_client_workers import ClientSpec

    return ClientSpec(
        client=L37Client.RUST,
        display_name='Rust',
        worker_service='worker-rust',
        reaper_service='reaper-rust',
        client_service='client-rust',
        worker_app_name='w',
        worker_session_app_name='ws',
        reaper_app_name='r',
        reaper_session_app_name='rs',
        ctl_prefix=('horsies-fault-rust', 'ctl'),
        direct_db_url='postgresql://h/db',
        db_name='db',
        metrics_url='http://w:9100',
    )


def _exec_env(reply: tuple[int, str, str], calls: list[dict[str, Any]]) -> Any:
    def exec_run_split(service: str, cmd: list[str], *, timeout: float, env: Any) -> tuple[int, str, str]:
        calls.append({'service': service, 'cmd': cmd, 'timeout': timeout, 'env': env})
        return reply

    return SimpleNamespace(docker=SimpleNamespace(exec_run_split=exec_run_split))


def test_ctl_json_reads_the_whole_reply_or_its_last_line() -> None:
    from faults.tier1.tests.test_l37_client_workers import _ctl_json

    calls: list[dict[str, Any]] = []
    env = _exec_env((0, '{"a": 1}\n', ''), calls)
    assert asyncio.run(_ctl_json(env, _client_spec(), ['x'], timeout_s=5.0, exec_env={'K': '1'})) == {'a': 1}
    assert calls[0]['cmd'] == ['horsies-fault-rust', 'ctl', 'x']
    assert calls[0]['env'] == {'K': '1'} and calls[0]['timeout'] == 5.0

    log_then_json = _exec_env((0, 'a log line\n\n{"b": 2}\n', ''), [])
    assert asyncio.run(_ctl_json(log_then_json, _client_spec(), ['x'])) == {'b': 2}


@pytest.mark.parametrize(
    ('reply', 'error'),
    [
        ((1, '{"a": 1}', 'boom'), RuntimeError),
        ((0, '  \n', 'nothing'), RuntimeError),
        ((0, 'not json\nstill not json', ''), json.JSONDecodeError),
    ],
)
def test_ctl_json_refuses_a_failed_or_empty_reply(reply: tuple[int, str, str], error: type[Exception]) -> None:
    from faults.tier1.tests.test_l37_client_workers import _ctl_json

    with pytest.raises(error):
        asyncio.run(_ctl_json(_exec_env(reply, []), _client_spec(), ['x']))


@dataclass
class _GateProbe:
    """A scripted gated ctl: ``marker_after`` polls before the marker shows, ``reply`` once released."""

    reply: object
    marker: object | None = None
    marker_after: int = 0
    end_without_marker: bool = False
    released: list[bool] = field(default_factory=list[bool])
    opened: list[str] = field(default_factory=list[str])
    polls: int = 0

    async def launch(self) -> object:
        while not self.released and not self.end_without_marker:
            await asyncio.sleep(0.001)
        return self.reply

    def read_marker(self) -> object | None:
        self.polls += 1
        return self.marker if self.polls > self.marker_after else None

    def release_gate(self) -> None:
        self.released.append(True)


def _run_gated(probe: _GateProbe, on_open: Callable[[str], Any] | None = None, *, open_timeout_s: float = 1.0) -> Any:
    from faults.tier1.tests.test_l47_l48_send_in_caller_tx import run_gated_ctl_tx

    async def default_on_open(command_id: str) -> None:
        probe.opened.append(command_id)

    return asyncio.run(
        run_gated_ctl_tx(
            launch=probe.launch,
            read_marker=probe.read_marker,
            release_gate=probe.release_gate,
            on_open=on_open or default_on_open,
            open_timeout_s=open_timeout_s,
            probe_timeout_s=0.2,
            drain_timeout_s=0.2,
            poll_s=0.001,
        ),
    )


def test_gated_ctl_tx_runs_on_open_then_releases_the_gate() -> None:
    probe = _GateProbe(reply={'outcome': 'commit_failed', 'command_id': 'c1', 'error': _ERR}, marker={'command_id': 'c1'})
    outcome = _run_gated(probe)
    assert outcome == TxCommitFailed('c1', TxPhaseError(TxPhase.COMMIT, TxErrorKind.CONNECTION, None, 'reset'))
    assert probe.opened == ['c1'] and probe.released == [True]


def test_gated_ctl_tx_returns_the_outcome_of_a_ctl_that_ended_before_its_marker() -> None:
    reply = {'outcome': 'not_opened', 'error': {**_ERR, 'phase': 'connect'}}
    probe = _GateProbe(reply=reply, end_without_marker=True)
    outcome = _run_gated(probe)
    assert outcome == TxNotOpened(TxPhaseError(TxPhase.CONNECT, TxErrorKind.CONNECTION, None, 'reset'))
    assert probe.opened == [] and probe.released == []


def test_gated_ctl_tx_refuses_a_commit_without_a_marker() -> None:
    probe = _GateProbe(reply={'outcome': 'committed', 'command_id': 'c1'}, end_without_marker=True)
    with pytest.raises(CtlReplyMalformed):
        _run_gated(probe)
    assert probe.released == [True]


def test_gated_ctl_tx_marker_timeout_releases_the_gate_and_drains() -> None:
    probe = _GateProbe(reply={'outcome': 'gate_not_released', 'command_id': 'c1'}, marker=None, marker_after=10**9)
    with pytest.raises(TimeoutError):
        _run_gated(probe, open_timeout_s=0.05)
    assert probe.released == [True] and probe.opened == []


def test_gated_ctl_tx_on_open_failure_releases_the_gate_and_reraises() -> None:
    probe = _GateProbe(reply={'outcome': 'committed', 'command_id': 'c1'}, marker={'command_id': 'c1'})

    async def failing_on_open(command_id: str) -> None:
        raise RuntimeError(f'probe failed for {command_id}')

    with pytest.raises(RuntimeError, match='probe failed for c1'):
        _run_gated(probe, failing_on_open)
    assert probe.released == [True]


def test_gated_ctl_tx_on_open_past_its_bound_is_a_timeout() -> None:
    probe = _GateProbe(reply={'outcome': 'committed', 'command_id': 'c1'}, marker={'command_id': 'c1'})

    async def slow_on_open(command_id: str) -> None:
        await asyncio.sleep(5)

    with pytest.raises(TimeoutError):
        _run_gated(probe, slow_on_open)
    assert probe.released == [True]


def test_gated_ctl_tx_refuses_a_malformed_marker() -> None:
    probe = _GateProbe(reply={'outcome': 'committed', 'command_id': 'c1'}, marker={'queued': True})
    with pytest.raises(CtlReplyMalformed):
        _run_gated(probe)
    assert probe.released == [True]


# --------------------------------------------------------------------------- #
# Python driver errors and send errors
# --------------------------------------------------------------------------- #


def test_python_phase_error_reads_sqlstate_and_the_lost_connection() -> None:
    from faults.tier1.tests.test_l47_l48_send_in_caller_tx import python_phase_error

    lost = python_phase_error(TxPhase.COMMIT, psycopg.OperationalError('server closed the connection'), connection_lost=True)
    assert (lost.kind, lost.sqlstate) == (TxErrorKind.CONNECTION, None)

    driver = python_phase_error(TxPhase.COMMIT, psycopg.InterfaceError('bad state'), connection_lost=False)
    assert driver.kind is TxErrorKind.DRIVER

    unique = psycopg.errors.UniqueViolation('duplicate key')
    sql = python_phase_error(TxPhase.INSERT, unique, connection_lost=False)
    assert (sql.kind, sql.sqlstate, sql.phase) == (TxErrorKind.SQL, '23505', TxPhase.INSERT)

    admin = psycopg.errors.AdminShutdown('terminating connection')
    wrapped = SAOperationalError('COMMIT', {}, admin)
    shutdown = python_phase_error(TxPhase.COMMIT, wrapped, connection_lost=False)
    assert (shutdown.kind, shutdown.sqlstate) == (TxErrorKind.CONNECTION, '57P01')

    failure = psycopg.errors.ConnectionFailure('connection failure')
    assert python_phase_error(TxPhase.COMMIT, failure, connection_lost=False).kind is TxErrorKind.CONNECTION


def _statement_failed(sql_state: object) -> Any:
    from horsies import CallerTransactionAfter, SendInRetry, TaskSendInStatementFailed

    return TaskSendInStatementFailed(
        database='core',
        sql_state=cast(Any, sql_state),
        driver_error=RuntimeError('driver'),
        message='statement failed',
        transaction_after=CallerTransactionAfter.ABORTED,
        retry=SendInRetry.WHOLE_TRANSACTION,
    )


def test_python_send_error_classifies_each_error() -> None:
    from horsies import (
        CallerTransactionAfter,
        ConnectionLostSqlState,
        MalformedSqlState,
        NoSqlState,
        SendInRetry,
        ServerSqlState,
        TaskSendInRowRefused,
    )

    from faults.tier1.tests.test_l47_l48_send_in_caller_tx import python_send_error

    assert python_send_error(_statement_failed(ServerSqlState('08006'))).kind is TxErrorKind.CONNECTION
    assert python_send_error(_statement_failed(ServerSqlState('42P01'))).kind is TxErrorKind.SQL
    assert python_send_error(_statement_failed(MalformedSqlState('x'))).kind is TxErrorKind.SQL
    assert python_send_error(_statement_failed(ConnectionLostSqlState())).kind is TxErrorKind.CONNECTION
    assert python_send_error(_statement_failed(NoSqlState())).kind is TxErrorKind.DRIVER
    refused = TaskSendInRowRefused(
        database='core',
        detail='row',
        message='row refused',
        transaction_after=CallerTransactionAfter.MAY_HAVE_WRITTEN,
        retry=SendInRetry.NEVER,
    )
    assert python_send_error(refused).kind is TxErrorKind.REFUSED
    assert python_send_error(refused).phase is TxPhase.SEND_IN


# --------------------------------------------------------------------------- #
# The ctl arguments of a transaction (the protocol of the Rust and TypeScript ctl)
# --------------------------------------------------------------------------- #


def test_client_tx_arguments_match_the_ctl_protocol() -> None:
    from faults.tier1.tests.test_l47_l48_send_in_caller_tx import (
        CallerTaskKind,
        ClientPort,
        InsertOrder,
        OnConflict,
        RerunInTx,
        SendInTx,
        SkipOrder,
    )

    env = SimpleNamespace(producer_proxy_db_url='postgresql://u:p@toxiproxy:15433/horsies_faults?application_name=x')
    port = ClientPort(cast(Any, env), _client_spec(), 'sqlx', 'run1')
    send = SendInTx('fault_app', CallerTaskKind.L47, InsertOrder('o1', OnConflict.FAIL), 'k1', 'label1')
    args = port._tx_args(send, ['-', '-', '-'])  # pyright: ignore[reportPrivateUsage]
    assert args[0] == 'send-in-tx' and len(args) == 13
    assert args[1:4] == ['sqlx', 'postgresql://u:p@toxiproxy:15433/db?application_name=fault_app', 'fault_app']
    assert args[4:] == ['l47', 'o1', 'false', 'k1', 'label1', 'run1', '-', '-', '-']

    replay = SendInTx('fault_app', CallerTaskKind.L47, SkipOrder(), 'k1', 'label1')
    assert port._tx_args(replay, ['m', 'g', '45.0'])[5:7] == ['-', 'false']  # pyright: ignore[reportPrivateUsage]

    rerun = RerunInTx('fault_app', 'src1', InsertOrder('o2', OnConflict.DO_NOTHING), 'k2')
    rerun_args = port._tx_args(rerun, ['m', 'g', '45.0'])  # pyright: ignore[reportPrivateUsage]
    assert rerun_args[0] == 'rerun-in-tx' and len(rerun_args) == 12
    assert rerun_args[4:] == ['src1', 'o2', 'true', 'k2', 'run1', 'm', 'g', '45.0']


def test_transaction_bounds_fit_together() -> None:
    from faults.tier1.tests import test_l47_l48_send_in_caller_tx as rows

    assert rows.TX_COMMIT_GATE_WAIT_S > rows.OPEN_TX_PROBE_TIMEOUT_S
    assert rows.CTL_GATED_TX_TIMEOUT_S > rows.TX_OPEN_TIMEOUT_S + rows.TX_COMMIT_GATE_WAIT_S
    assert rows.CTL_UNGATED_TX_TIMEOUT_S > rows.TX_OPEN_TIMEOUT_S
    assert rows.CTL_READ_TIMEOUT_S * 1000 > rows.RESULT_WAIT_MS


# --------------------------------------------------------------------------- #
# Row steps on a scripted port: each outcome reaches its verdict
# --------------------------------------------------------------------------- #

_LOST = TxPhaseError(TxPhase.COMMIT, TxErrorKind.CONNECTION, None, 'reset')
_REFUSED = TxPhaseError(TxPhase.SEND_IN, TxErrorKind.REFUSED, None, 'refused')


@dataclass
class _ScriptedPort:
    """A ``CallerTxPort`` that answers from scripts: ``outcomes`` per ``run_tx`` call (a gated call
    runs ``on_open`` with the command id of its outcome), ``reads`` per command id, ``ids`` per
    ``task_ids`` call. ``fail_ids_after`` raises on that ``task_ids`` call."""

    outcomes: list[CallerTxOutcome]
    reads: dict[str, object]
    ids: list[frozenset[str]]
    keyed: str = 'c2'
    fail_ids_after: int | None = None
    ids_calls: int = 0

    async def run_tx(self, spec: object, gate: object) -> CallerTxOutcome:
        from faults.tier1.tests.test_l47_l48_send_in_caller_tx import Gated

        outcome = self.outcomes.pop(0)
        match (gate, outcome):
            case (Gated(on_open=on_open), TxCommitted(command_id=cid) | TxCommitFailed(command_id=cid)):
                await on_open(cid)
            case _:
                pass
        return outcome

    async def read_command(self, kind: object, command_id: str) -> Any:
        return self.reads[command_id]

    async def task_ids(self, kind: object) -> frozenset[str]:
        self.ids_calls += 1
        if self.fail_ids_after is not None and self.ids_calls > self.fail_ids_after:
            raise RuntimeError('ctl list-task-ids failed')
        return self.ids.pop(0)

    async def wait_terminal(self, kind: object, task_id: str) -> TerminalTask:
        return TerminalTask(task_id, 'COMPLETED', None, 1)

    async def read_result(self, kind: object, task_id: str) -> Any:
        return ResultSucceeded(self.expected_value)

    async def keyed_send(self, kind: object, idem_key: str, label: str) -> str:
        return self.keyed

    async def send_rerun_source(self, run_id: str, case_id: str, label: str) -> str:
        raise AssertionError('no rerun in these scripts')

    def register_keyed_task(self, kind: object, idem_key: str, label: str, task_id: str) -> None:
        return None

    expected_value: str = ''


def _patch_row_io(monkeypatch: pytest.MonkeyPatch, order_counts: list[int]) -> None:
    from faults.tier1.tests import test_l47_l48_send_in_caller_tx as rows

    async def proven(ctx: object, app_name: str) -> OpenBackendProof:
        return OpenBackendProof.PROVEN

    async def gone(ctx: object, app_name: str) -> bool:
        return True

    async def orders(ctx: object, order_key: str) -> int:
        return order_counts.pop(0)

    async def toxic(ctx: object, *, toxic_name: str, stream: str) -> bool:
        return True

    monkeypatch.setattr(rows, '_prove_open_backend', proven)
    monkeypatch.setattr(rows, '_backend_gone', gone)
    monkeypatch.setattr(rows, '_order_count', orders)
    monkeypatch.setattr(rows, '_install_toxic', toxic)
    monkeypatch.setattr(rows, '_restore_producer_proxy_checked', lambda env, errors, *, label: None)


def _row_ctx() -> Any:
    from faults.tier1.tests.test_l47_l48_send_in_caller_tx import RowContext

    env = SimpleNamespace(mark_fault_injected=lambda label: None)
    return RowContext(fault_env=cast(Any, env), row_id='L47-test', run_id='l47_abcdefghij', db_url='postgresql://h/db')


def _l47_port(**overrides: Any) -> _ScriptedPort:
    outcomes: list[CallerTxOutcome] = [
        TxCommitFailed('c1', _LOST),
        TxCommitted('c2'),
        TxCommitted('c3'),
    ]
    port = _ScriptedPort(
        outcomes=overrides.pop('outcomes', outcomes),
        reads={'c1': ReadNotRecorded(), 'c2': ReadTaskEnqueued('c2'), 'c3': ReadTaskKeyReplayed('c2')},
        ids=[frozenset(), frozenset(), frozenset({'c2'})],
        **overrides,
    )
    port.expected_value = 'l47_ok:l47_l47_abcdefghij'
    return port


def _run_l47(port: _ScriptedPort, monkeypatch: pytest.MonkeyPatch, order_counts: list[int]) -> Any:
    from faults.tier1.tests.test_l47_l48_send_in_caller_tx import Cell, CellRun, _decide_cell, _run_cell_steps

    _patch_row_io(monkeypatch, order_counts)
    run = CellRun()
    asyncio.run(_run_cell_steps(Cell.L47, cast(Any, port), _row_ctx(), run))
    return run, _decide_cell(Cell.L47, run, driver='sqlx', setup_failed=False)


def test_l47_steps_green_on_the_expected_outcomes(monkeypatch: pytest.MonkeyPatch) -> None:
    from faults.tier1.harness.verdicts import Verdict

    run, decision = _run_l47(_l47_port(), monkeypatch, [0, 0, 1])
    assert run.post_fault_error is None, run.post_fault_error
    assert decision.verdict is Verdict.GREEN, decision


def test_l47_replay_commit_on_a_lost_connection_is_inconclusive(monkeypatch: pytest.MonkeyPatch) -> None:
    from faults.tier1.harness.verdicts import Verdict

    port = _l47_port(outcomes=[TxCommitFailed('c1', _LOST), TxCommitted('c2'), TxCommitFailed('c3', _LOST)])
    run, decision = _run_l47(port, monkeypatch, [0, 0, 1])
    assert run.l47.replay_operational_error is not None
    assert (decision.verdict, decision.reason) == (Verdict.INCONCLUSIVE, 'replay_operational_error')


def test_l47_replay_refused_is_red(monkeypatch: pytest.MonkeyPatch) -> None:
    from faults.tier1.harness.verdicts import Verdict

    port = _l47_port(outcomes=[TxCommitFailed('c1', _LOST), TxCommitted('c2'), TxSendNotQueued(_REFUSED)])
    run, decision = _run_l47(port, monkeypatch, [0, 0, 1])
    assert run.l47.replay_operational_error is None and run.l47.replay_product_error is not None
    assert (decision.verdict, decision.reason) == (Verdict.RED, 'product_defect')


def test_l47_retry_refused_is_red_and_retry_connection_loss_inconclusive(monkeypatch: pytest.MonkeyPatch) -> None:
    from faults.tier1.harness.verdicts import Verdict

    refused = _l47_port(outcomes=[TxCommitFailed('c1', _LOST), TxSendNotQueued(_REFUSED)])
    refused.ids = [frozenset(), frozenset(), frozenset()]
    run, decision = _run_l47(refused, monkeypatch, [0, 0, 0])
    assert not run.l47.retry_send_in_queued and run.l47.retry_operational_error is None
    assert (decision.verdict, decision.reason) == (Verdict.RED, 'product_defect')

    lost = _l47_port(outcomes=[TxCommitFailed('c1', _LOST), TxCommitFailed('c2', _LOST)])
    lost.ids = [frozenset(), frozenset(), frozenset()]
    run, decision = _run_l47(lost, monkeypatch, [0, 0, 0])
    assert (decision.verdict, decision.reason) == (Verdict.INCONCLUSIVE, 'retry_operational_error')


def test_l47_commit_that_reached_the_server_is_fault_not_proven(monkeypatch: pytest.MonkeyPatch) -> None:
    from faults.tier1.harness.verdicts import Verdict

    port = _l47_port(outcomes=[TxCommitFailed('c1', _LOST), TxCommitted('c2'), TxCommitted('c3')])
    _run, decision = _run_l47(port, monkeypatch, [0, 1, 1])
    assert (decision.verdict, decision.reason) == (Verdict.INCONCLUSIVE, 'fault_not_proven')


def test_l47_main_transaction_that_never_opened_is_a_main_error(monkeypatch: pytest.MonkeyPatch) -> None:
    from faults.tier1.harness.verdicts import Verdict

    not_opened = TxNotOpened(TxPhaseError(TxPhase.CONNECT, TxErrorKind.CONNECTION, None, 'refused'))
    port = _l47_port(outcomes=[not_opened])
    run, decision = _run_l47(port, monkeypatch, [])
    assert run.post_fault_error is not None and 'not opened' in run.post_fault_error
    assert (decision.verdict, decision.reason) == (Verdict.INCONCLUSIVE, 'post_fault_harness_error')


def test_l48_control_error_never_hides_a_red_of_the_main_steps(monkeypatch: pytest.MonkeyPatch) -> None:
    from faults.tier1.harness.verdicts import Verdict
    from faults.tier1.tests.test_l47_l48_send_in_caller_tx import Cell, CellRun, _decide_cell, _run_cell_steps

    _patch_row_io(monkeypatch, [1])
    port = _ScriptedPort(
        outcomes=[TxCommitFailed('c1', _LOST), TxCommitted('c2')],
        reads={'c1': ReadTaskEnqueued('c1'), 'c2': ReadTaskKeyReplayed('c1')},
        # Two new tasks for one key in the main steps: a product fact.
        ids=[frozenset(), frozenset({'c1', 'extra'})],
        keyed='c1',
        fail_ids_after=2,
    )
    port.expected_value = 'l48_send_in_ok:l48s_l47_abcdefghij'
    run = CellRun()
    asyncio.run(_run_cell_steps(Cell.L48_SEND_IN, cast(Any, port), _row_ctx(), run))
    assert run.post_fault_error is None, run.post_fault_error
    assert run.control_error is not None and 'list-task-ids' in run.control_error
    decision = _decide_cell(Cell.L48_SEND_IN, run, driver='pg', setup_failed=False)
    assert (decision.verdict, decision.reason) == (Verdict.RED, 'product_defect')
