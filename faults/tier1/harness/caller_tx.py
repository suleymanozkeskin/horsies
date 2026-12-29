"""Typed outcomes of one caller transaction in the send-in and rerun-in rows (L47, L48).

The six drivers (Python ``psycopg`` and SQLAlchemy in process; Rust ``sqlx`` and ``tokio-postgres``,
TypeScript ``pg`` and ``postgres.js`` through the client ``ctl``) report each caller transaction as one
``CallerTxOutcome``: the phase that failed (connect, ``BEGIN``, the order insert, the send, ``COMMIT``)
with the kind of its error. ``ungated_step_facts`` and ``gated_step_facts`` map an outcome to the facts
of a row step by one rule for every driver: a lost connection or a driver failure is operational
(INCONCLUSIVE); a refusal of Perennial or a SQL error is a product fact (RED path).

The parsers read the JSON replies of the Rust and TypeScript ``ctl``. A reply that does not have the
shape of its command raises ``CtlReplyMalformed`` (a ``RuntimeError``), which a row records as an
operational error. Everything here is pure.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from enum import Enum
from typing import Final, cast

CONNECTION_SQLSTATE_CLASS: Final = '08'
# The server shuts down (admin, crash, cannot connect now): the connection ends with it.
SERVER_SHUTDOWN_SQLSTATES: Final = frozenset({'57P01', '57P02', '57P03'})
IDLE_IN_TRANSACTION_STATE: Final = 'idle in transaction'


class TxPhase(str, Enum):
    """The step of a caller transaction in which an error came."""

    CONNECT = 'connect'
    BEGIN = 'begin'
    INSERT = 'insert'
    SEND_IN = 'send_in'
    COMMIT = 'commit'


class TxErrorKind(str, Enum):
    """What an error of a caller transaction is.

    ``CONNECTION``: the caller's connection is lost or never opened (SQLSTATE class ``08``, a server
    shutdown ``57P01``-``57P03``, or the driver reports it gone), or the app's handle could not
    connect. ``SQL``: the server refused a
    statement with another SQLSTATE, or with none. ``REFUSED``: Perennial refused the command.
    ``DRIVER``: the driver failed with no server reply and no lost connection.
    """

    CONNECTION = 'connection'
    SQL = 'sql'
    REFUSED = 'refused'
    DRIVER = 'driver'


@dataclass(frozen=True, slots=True)
class TxPhaseError:
    """One failed phase: ``sqlstate`` is ``None`` when the driver gave no SQLSTATE."""

    phase: TxPhase
    kind: TxErrorKind
    sqlstate: str | None
    detail: str

    def text(self) -> str:
        """The phase, kind, SQLSTATE and detail on one line. Pure."""
        state = f'/{self.sqlstate}' if self.sqlstate is not None else ''
        return f'{self.phase.value}/{self.kind.value}{state}: {self.detail}'


@dataclass(frozen=True, slots=True)
class TxNotOpened:
    """Connect, ``BEGIN`` or the order insert failed; nothing was sent."""

    error: TxPhaseError


@dataclass(frozen=True, slots=True)
class TxSendNotQueued:
    """The send returned an error; the transaction was rolled back."""

    error: TxPhaseError


@dataclass(frozen=True, slots=True)
class TxGateNotReleased:
    """The commit gate was not released within the wait; the transaction was rolled back."""

    command_id: str


@dataclass(frozen=True, slots=True)
class TxCommitted:
    command_id: str


@dataclass(frozen=True, slots=True)
class TxCommitFailed:
    command_id: str
    error: TxPhaseError


type CallerTxOutcome = TxNotOpened | TxSendNotQueued | TxGateNotReleased | TxCommitted | TxCommitFailed


def is_operational(kind: TxErrorKind) -> bool:
    """Whether an error of ``kind`` says nothing about the product: a lost connection or a driver
    failure. Pure."""
    match kind:
        case TxErrorKind.CONNECTION | TxErrorKind.DRIVER:
            return True
        case TxErrorKind.SQL | TxErrorKind.REFUSED:
            return False


def kind_of_sqlstate(sqlstate: str | None, *, connection_lost: bool) -> TxErrorKind:
    """The kind of a driver error by the rule of the product's adapters: a SQLSTATE of class ``08``
    or of a server shutdown is a connection error, any other a SQL error; with none, a connection
    that the driver reports gone is a connection error, else a driver error. Pure."""
    match sqlstate:
        case str() as code if code.startswith(CONNECTION_SQLSTATE_CLASS) or code in SERVER_SHUTDOWN_SQLSTATES:
            return TxErrorKind.CONNECTION
        case str():
            return TxErrorKind.SQL
        case None if connection_lost:
            return TxErrorKind.CONNECTION
        case None:
            return TxErrorKind.DRIVER


@dataclass(frozen=True, slots=True)
class GatedStepFacts:
    """The facts of a gated step (the faulted attempt, the uncommitted control).

    ``step_error`` names a step that failed before or around the gate: an operational error. The
    commit facts hold only after a queued send.
    """

    queued: bool
    send_error: str | None
    commit_connection_error: bool
    commit_error: str | None
    step_error: str | None


def gated_step_facts(outcome: CallerTxOutcome) -> GatedStepFacts:
    """The facts of a gated step from its outcome. Pure."""
    match outcome:
        case TxNotOpened(error=error):
            return _gated(queued=False, step_error=f'not opened: {error.text()}')
        case TxSendNotQueued(error=error):
            return _gated(queued=False, send_error=error.text())
        case TxGateNotReleased(command_id=command_id):
            return _gated(queued=True, step_error=f'commit gate not released for {command_id}')
        case TxCommitted():
            return _gated(queued=True)
        case TxCommitFailed(error=error):
            return _gated(
                queued=True,
                commit_connection_error=error.kind is TxErrorKind.CONNECTION,
                commit_error=error.text(),
            )


def _gated(
    *,
    queued: bool,
    send_error: str | None = None,
    commit_connection_error: bool = False,
    commit_error: str | None = None,
    step_error: str | None = None,
) -> GatedStepFacts:
    return GatedStepFacts(
        queued=queued,
        send_error=send_error,
        commit_connection_error=commit_connection_error,
        commit_error=commit_error,
        step_error=step_error,
    )


@dataclass(frozen=True, slots=True)
class UngatedStepFacts:
    """The facts of an ungated step (the keyed retry, the replay).

    ``operational_error`` is set for a lost connection or a driver failure in any phase: the step
    proves nothing. A SQL error or a refusal leaves it ``None`` and shows as ``queued`` or
    ``committed`` False. ``command_id`` is the id of a queued send.
    """

    queued: bool
    committed: bool
    command_id: str | None
    operational_error: str | None
    product_error: str | None


def ungated_step_facts(outcome: CallerTxOutcome) -> UngatedStepFacts:
    """The facts of an ungated step from its outcome. Pure."""
    match outcome:
        case TxNotOpened(error=error) | TxSendNotQueued(error=error) if is_operational(error.kind):
            return _ungated(queued=False, committed=False, operational_error=error.text())
        case TxNotOpened(error=error) | TxSendNotQueued(error=error):
            return _ungated(queued=False, committed=False, product_error=error.text())
        case TxGateNotReleased(command_id=command_id):
            return _ungated(
                queued=True,
                committed=False,
                command_id=command_id,
                operational_error=f'commit gate not released for {command_id}',
            )
        case TxCommitted(command_id=command_id):
            return _ungated(queued=True, committed=True, command_id=command_id)
        case TxCommitFailed(command_id=command_id, error=error) if is_operational(error.kind):
            return _ungated(queued=True, committed=False, command_id=command_id, operational_error=error.text())
        case TxCommitFailed(command_id=command_id, error=error):
            return _ungated(queued=True, committed=False, command_id=command_id, product_error=error.text())


def _ungated(
    *,
    queued: bool,
    committed: bool,
    command_id: str | None = None,
    operational_error: str | None = None,
    product_error: str | None = None,
) -> UngatedStepFacts:
    return UngatedStepFacts(
        queued=queued,
        committed=committed,
        command_id=command_id,
        operational_error=operational_error,
        product_error=product_error,
    )


# --------------------------------------------------------------------------- #
# Reads of a command, a task and a result
# --------------------------------------------------------------------------- #


@dataclass(frozen=True, slots=True)
class CommandIdNotParsed:
    """The command id text did not parse to a command id of its kind."""


@dataclass(frozen=True, slots=True)
class ReadNotRecorded:
    pass


@dataclass(frozen=True, slots=True)
class ReadPending:
    pass


@dataclass(frozen=True, slots=True)
class ReadTaskEnqueued:
    task_id: str


@dataclass(frozen=True, slots=True)
class ReadTaskKeyReplayed:
    task_id: str


@dataclass(frozen=True, slots=True)
class ReadRerunEnqueued:
    task_id: str
    source_task_id: str
    rerun_root_task_id: str


@dataclass(frozen=True, slots=True)
class ReadRerunKeyReplayed:
    task_id: str


@dataclass(frozen=True, slots=True)
class ReadRefused:
    detail: str


type CommandRead = (
    CommandIdNotParsed
    | ReadNotRecorded
    | ReadPending
    | ReadTaskEnqueued
    | ReadTaskKeyReplayed
    | ReadRerunEnqueued
    | ReadRerunKeyReplayed
    | ReadRefused
)


@dataclass(frozen=True, slots=True)
class TerminalTask:
    """A task in a terminal status: ``error_code`` is ``None`` for a task that recorded none."""

    task_id: str
    status: str
    error_code: str | None
    attempt_count: int


@dataclass(frozen=True, slots=True)
class ResultSucceeded:
    value: str


@dataclass(frozen=True, slots=True)
class ResultFailed:
    error_code: str


@dataclass(frozen=True, slots=True)
class ResultReadFailed:
    detail: str


type ResultRead = ResultSucceeded | ResultFailed | ResultReadFailed


# --------------------------------------------------------------------------- #
# The proof that the caller's transaction runs on one backend through the proxy
# --------------------------------------------------------------------------- #


@dataclass(frozen=True, slots=True)
class BackendRow:
    """One ``pg_stat_activity`` row: ``state`` and ``client_addr`` as PostgreSQL gives them (``None``
    for NULL)."""

    state: str | None
    client_addr: str | None


class OpenBackendProof(str, Enum):
    """What a server sample says about the backend of an open caller transaction."""

    PROVEN = 'proven'
    NO_BACKEND = 'no_backend'
    MANY_BACKENDS = 'many_backends'
    NOT_IDLE_IN_TRANSACTION = 'not_idle_in_transaction'
    PROXY_ADDRESS_UNKNOWN = 'proxy_address_unknown'
    NOT_THROUGH_PROXY = 'not_through_proxy'


def decide_open_backend(rows: tuple[BackendRow, ...], proxy_addresses: frozenset[str]) -> OpenBackendProof:
    """``PROVEN`` iff the sample has exactly one backend, ``idle in transaction``, whose client
    address is an address of the proxy. Pure."""
    match len(rows):
        case 0:
            return OpenBackendProof.NO_BACKEND
        case 1:
            return _single_backend_proof(rows[0], proxy_addresses)
        case _:
            return OpenBackendProof.MANY_BACKENDS


def _single_backend_proof(row: BackendRow, proxy_addresses: frozenset[str]) -> OpenBackendProof:
    if row.state != IDLE_IN_TRANSACTION_STATE:
        return OpenBackendProof.NOT_IDLE_IN_TRANSACTION
    if not proxy_addresses:
        return OpenBackendProof.PROXY_ADDRESS_UNKNOWN
    if row.client_addr is None or row.client_addr not in proxy_addresses:
        return OpenBackendProof.NOT_THROUGH_PROXY
    return OpenBackendProof.PROVEN


# --------------------------------------------------------------------------- #
# Parsers of the Rust and TypeScript ctl replies
# --------------------------------------------------------------------------- #


class CtlReplyMalformed(RuntimeError):
    """A ctl reply that does not have the shape of its command."""


def _object(payload: object, *, reply: str) -> Mapping[str, object]:
    match payload:
        case dict():
            items = cast('dict[object, object]', payload)
            return {str(key): value for key, value in items.items()}
        case _:
            raise CtlReplyMalformed(f'{reply} reply is not a JSON object: {payload!r}')


def _list(payload: object, *, reply: str) -> list[object]:
    match payload:
        case list():
            return list(cast('list[object]', payload))
        case _:
            raise CtlReplyMalformed(f'{reply} is not a JSON list: {payload!r}')


def _text(fields: Mapping[str, object], key: str, *, reply: str) -> str:
    match fields.get(key):
        case str() as value:
            return value
        case other:
            raise CtlReplyMalformed(f'{reply} reply field {key!r} is not text: {other!r} in {dict(fields)!r}')


def _optional_text(fields: Mapping[str, object], key: str, *, reply: str) -> str | None:
    if key not in fields:
        raise CtlReplyMalformed(f'{reply} reply has no field {key!r}: {dict(fields)!r}')
    match fields[key]:
        case None:
            return None
        case str() as value:
            return value
        case other:
            raise CtlReplyMalformed(f'{reply} reply field {key!r} is not text or null: {other!r}')


def _enum_value[E: Enum](enum_type: type[E], raw: str, *, reply: str) -> E:
    for member in enum_type:
        if member.value == raw:
            return member
    raise CtlReplyMalformed(f'{reply} reply has an unknown {enum_type.__name__} {raw!r}')


def parse_phase_error(payload: object) -> TxPhaseError:
    """``{"phase", "kind", "sqlstate", "detail"}``."""
    fields = _object(payload, reply='tx error')
    return TxPhaseError(
        phase=_enum_value(TxPhase, _text(fields, 'phase', reply='tx error'), reply='tx error'),
        kind=_enum_value(TxErrorKind, _text(fields, 'kind', reply='tx error'), reply='tx error'),
        sqlstate=_optional_text(fields, 'sqlstate', reply='tx error'),
        detail=_text(fields, 'detail', reply='tx error'),
    )


def parse_tx_outcome(payload: object) -> CallerTxOutcome:
    """The reply of ``send-in-tx`` and ``rerun-in-tx``: ``{"outcome": ..., ...}``."""
    fields = _object(payload, reply='tx outcome')
    match _text(fields, 'outcome', reply='tx outcome'):
        case 'not_opened':
            return TxNotOpened(error=parse_phase_error(fields.get('error')))
        case 'send_not_queued':
            return TxSendNotQueued(error=parse_phase_error(fields.get('error')))
        case 'gate_not_released':
            return TxGateNotReleased(command_id=_text(fields, 'command_id', reply='tx outcome'))
        case 'committed':
            return TxCommitted(command_id=_text(fields, 'command_id', reply='tx outcome'))
        case 'commit_failed':
            return TxCommitFailed(
                command_id=_text(fields, 'command_id', reply='tx outcome'),
                error=parse_phase_error(fields.get('error')),
            )
        case other:
            raise CtlReplyMalformed(f'tx outcome reply has an unknown outcome {other!r}')


def parse_open_marker(payload: object) -> str:
    """The ready marker of a gated transaction: ``{"command_id": ...}``; the command id."""
    return _text(_object(payload, reply='open marker'), 'command_id', reply='open marker')


def parse_command_read(payload: object) -> CommandRead:
    """The reply of ``command-result``: ``{"kind": ..., ...}``."""
    fields = _object(payload, reply='command-result')
    reply = 'command-result'
    match _text(fields, 'kind', reply=reply):
        case 'not_parsed':
            return CommandIdNotParsed()
        case 'not_recorded':
            return ReadNotRecorded()
        case 'pending':
            return ReadPending()
        case 'task_enqueued':
            return ReadTaskEnqueued(task_id=_text(fields, 'task_id', reply=reply))
        case 'task_key_replayed':
            return ReadTaskKeyReplayed(task_id=_text(fields, 'task_id', reply=reply))
        case 'rerun_enqueued':
            return ReadRerunEnqueued(
                task_id=_text(fields, 'task_id', reply=reply),
                source_task_id=_text(fields, 'source_task_id', reply=reply),
                rerun_root_task_id=_text(fields, 'rerun_root_task_id', reply=reply),
            )
        case 'rerun_key_replayed':
            return ReadRerunKeyReplayed(task_id=_text(fields, 'task_id', reply=reply))
        case 'refused':
            return ReadRefused(detail=_text(fields, 'detail', reply=reply))
        case other:
            raise CtlReplyMalformed(f'command-result reply has an unknown kind {other!r}')


def parse_task_ids(payload: object) -> frozenset[str]:
    """The reply of ``list-task-ids``: ``{"task_ids": [<text>, ...]}``."""
    raw_ids = _list(_object(payload, reply='list-task-ids').get('task_ids'), reply='list-task-ids field task_ids')
    task_ids = frozenset(tid for tid in raw_ids if isinstance(tid, str))
    if len(task_ids) != len(raw_ids):
        raise CtlReplyMalformed(f'list-task-ids reply field task_ids is not a list of distinct text: {raw_ids!r}')
    return task_ids


def parse_task_id(payload: object, *, reply: str) -> str:
    """The reply of a send: ``{"task_id": ...}``."""
    return _text(_object(payload, reply=reply), 'task_id', reply=reply)


def parse_terminal_task(payload: object, *, task_id: str) -> TerminalTask:
    """The reply of ``wait-tasks`` for the one task ``task_id``: a list of one task detail."""
    details = _list(payload, reply=f'wait-tasks reply for {task_id}')
    if len(details) != 1:
        raise CtlReplyMalformed(f'wait-tasks reply for {task_id} has {len(details)} details, not 1')
    fields = _object(details[0], reply='wait-tasks')
    found_id = _text(fields, 'task_id', reply='wait-tasks')
    if found_id != task_id:
        raise CtlReplyMalformed(f'wait-tasks reply is for task {found_id}, not {task_id}')
    return TerminalTask(
        task_id=found_id,
        status=_text(fields, 'status', reply='wait-tasks'),
        error_code=_optional_text(fields, 'error_code', reply='wait-tasks'),
        attempt_count=len(_list(fields.get('attempts'), reply='wait-tasks field attempts')),
    )


def parse_result_read(payload: object) -> ResultRead:
    """The reply of ``task-result``: ``{"kind": "succeeded" | "failed" | "read_error", ...}``."""
    fields = _object(payload, reply='task-result')
    match _text(fields, 'kind', reply='task-result'):
        case 'succeeded':
            return ResultSucceeded(value=_text(fields, 'value', reply='task-result'))
        case 'failed':
            return ResultFailed(error_code=_text(fields, 'error_code', reply='task-result'))
        case 'read_error':
            return ResultReadFailed(detail=_text(fields, 'detail', reply='task-result'))
        case other:
            raise CtlReplyMalformed(f'task-result reply has an unknown kind {other!r}')
