"""Live-worker E2E tests of the calls in a caller transaction (psycopg, asyncpg, SQLAlchemy; the outbox form).

One live worker serves the module. A commit makes the call happen exactly once (one run, one execution marker); a
rollback makes it never happen (no run, no marker, no outbox row). A held call is read by `app.held_answer`, and the
stored text of a held call reads back (`HeldCall.parse`) and gives the same answer with refs that carry the
definition of their runs.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import pathlib
import signal
import subprocess
import sys
import time
from collections import Counter
from collections.abc import AsyncGenerator, Awaitable, Callable, Generator, Iterator
from dataclasses import dataclass
from datetime import timedelta
from typing import LiteralString, Protocol, cast

import psutil
import psycopg
import pytest
from psycopg.rows import TupleRow

import perennial
from perennial import sets
from tests.conftest import create_temp_database, drop_temp_database
from tests.e2e.caller_tx_apps import (
    APP_DATABASE_NAME,
    DEFINITIONS,
    DbStepIn,
    Effect,
    GoSignal,
    TxFailure,
    app_databases_of_env,
    tx_effect,
    tx_fail,
    tx_db_flow,
    tx_flow,
    tx_flow_fail,
    tx_graph,
    tx_wait,
)
from tests.integration.test_pt_web_shell import asgi_get
from tests.json_support import json_list, json_object
from tests.transaction_support import unkeyed_calls

_PY_ROOT = pathlib.Path(__file__).resolve().parents[2]
_ANSWER_WAIT = timedelta(seconds=30)
_RUN_WAIT = timedelta(seconds=20)
_CLAIM_POLL = timedelta(seconds=5)
"""The claim poll of a worker (`CLAIM_POLL_INTERVAL` of the core): its claim turns drain every owed notice at least
this often."""
_NOTICE_APPLY_BOUND = _CLAIM_POLL / 2
"""A held call that the relay notice of its commit wakes is applied well before the claim poll: half of it."""
_APPLY_POLL_PAUSE = timedelta(milliseconds=20)
"""The answer poll of the apply-time test: short against its bound."""
_RECOVERY_CHECK_INTERVAL = timedelta(seconds=30)
"""The check interval of the recovery turn of a worker (the core's default `check_interval_micros`,
`core/model/src/core/config/recovery.rs`): its first full recovery turn, which relays every queued held command, comes one
interval after it serves."""

type _HeldVerbAnswer = (
    sets.HeldSendAnswer[perennial.AnyTaskRunRef]
    | sets.HeldKeyedSendAnswer[perennial.AnyTaskRunRef]
    | sets.HeldBatchSendAnswer[perennial.AnyTaskRunRef]
    | sets.HeldKeyedBatchSendAnswer[perennial.AnyTaskRunRef]
    | sets.HeldStartAnswer[perennial.AnyWorkflowRunRef]
    | sets.HeldKeyedStartAnswer[perennial.AnyWorkflowRunRef]
    | sets.HeldBatchStartAnswer[perennial.AnyWorkflowRunRef]
    | sets.HeldKeyedBatchStartAnswer[perennial.AnyWorkflowRunRef]
    | sets.HeldSignalAnswer[perennial.SignalSent]
    | sets.HeldSignalOrStartAnswer[perennial.AnyWorkflowRunRef, perennial.SignalSent]
    | sets.HeldRerunAnswer[perennial.AnyRunRef]
    | sets.HeldKeyedRerunAnswer[perennial.AnyRunRef]
)
type _HeldAnswer = sets.HeldAnswerOutcome[_HeldVerbAnswer]
type _TaskSendOutcome = (
    sets.TxSendOutcome[perennial.AnyTaskRunRef]
    | sets.OutboxSendOutcome[perennial.AnyTaskRunRef]
    | sets.TxKeyedSendOutcome[perennial.AnyTaskRunRef]
    | sets.OutboxKeyedSendOutcome[perennial.AnyTaskRunRef]
)
type _TaskSendBatchOutcome = (
    sets.TxBatchSendOutcome[perennial.AnyTaskRunRef]
    | sets.OutboxBatchSendOutcome[perennial.AnyTaskRunRef]
    | sets.TxKeyedBatchSendOutcome[perennial.AnyTaskRunRef]
    | sets.OutboxKeyedBatchSendOutcome[perennial.AnyTaskRunRef]
)
type _StartOutcome = (
    sets.TxStartOutcome[perennial.AnyWorkflowRunRef]
    | sets.OutboxStartOutcome[perennial.AnyWorkflowRunRef]
    | sets.TxKeyedStartOutcome[perennial.AnyWorkflowRunRef]
    | sets.OutboxKeyedStartOutcome[perennial.AnyWorkflowRunRef]
)
type _StartBatchOutcome = (
    sets.TxBatchStartOutcome[perennial.AnyWorkflowRunRef]
    | sets.OutboxBatchStartOutcome[perennial.AnyWorkflowRunRef]
    | sets.TxKeyedBatchStartOutcome[perennial.AnyWorkflowRunRef]
    | sets.OutboxKeyedBatchStartOutcome[perennial.AnyWorkflowRunRef]
)
type _SignalOutcome = (
    sets.TxSignalOutcome[perennial.SignalAwaitingReply[None]]
    | sets.OutboxSignalOutcome[perennial.SignalAwaitingReply[None]]
)
type _SignalOrStartOutcome = (
    sets.TxSignalOrStartOutcome[perennial.AnyWorkflowRunRef, perennial.SignalAwaitingReply[None]]
    | sets.OutboxSignalOrStartOutcome[perennial.AnyWorkflowRunRef, perennial.SignalAwaitingReply[None]]
)
type _RerunOutcome = (
    sets.TxTaskRerunOutcome[perennial.AnyTaskRunRef]
    | sets.TxWorkflowRerunOutcome[perennial.AnyWorkflowRunRef]
    | sets.OutboxRerunOutcome[perennial.AnyRunRef]
    | sets.TxKeyedRerunOutcome[perennial.AnyRunRef]
    | sets.OutboxKeyedRerunOutcome[perennial.AnyRunRef]
)


class _AsyncpgTransaction(Protocol):
    async def start(self) -> None: ...
    async def commit(self) -> None: ...
    async def rollback(self) -> None: ...


class _AsyncpgConnection(perennial.AsyncDbConnection, Protocol):
    def transaction(self) -> _AsyncpgTransaction: ...
    async def close(self) -> None: ...


@dataclass(frozen=True)
class LiveEnv:
    """The databases and the marker folder of one module run, and the worker that serves them."""

    db_url: str
    app_db_url: str
    marker_dir: pathlib.Path


@contextlib.contextmanager
def _worker_process(locator: str, env_vars: dict[str, str], log_path: pathlib.Path) -> Generator[subprocess.Popen[bytes]]:
    """A real `perennial.core.cli worker` process. Its output goes to a file (a pipe that nobody reads wedges the worker)."""
    env = dict(os.environ)
    env.update(env_vars)
    env['PERENNIAL_APP_LOCATOR'] = locator
    env['PYTHONPATH'] = str(_PY_ROOT)
    env['PYTHONDONTWRITEBYTECODE'] = '1'
    env['PYTHONFAULTHANDLER'] = '1'
    with log_path.open('wb') as log:
        proc = subprocess.Popen(
            [sys.executable, '-m', 'perennial.core.cli', 'worker', locator],
            cwd=str(_PY_ROOT),
            env=env,
            stdout=log,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
        try:
            yield proc
        finally:
            exited_by_itself = proc.poll()
            children: list[psutil.Process] = []
            with contextlib.suppress(psutil.NoSuchProcess):
                children = psutil.Process(proc.pid).children(recursive=True)
            if proc.poll() is None:
                proc.send_signal(signal.SIGTERM)
                try:
                    proc.wait(timeout=20)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=5)
            for child in children:
                with contextlib.suppress(psutil.NoSuchProcess):
                    if child.is_running() and child.status() != psutil.STATUS_ZOMBIE:
                        child.kill()
            # guarantee: O7
            assert exited_by_itself is None, f'the worker exited by itself with {exited_by_itself}: see {log_path}'


def _producer(env: LiveEnv) -> perennial.AsyncPerennial:
    """An app with no worker that knows the app database (a caller transaction on it needs the name)."""
    os.environ['PERENNIAL_APP_DATABASE_URL'] = env.app_db_url
    created = perennial.AsyncPerennial.create(
        DEFINITIONS,
        database=perennial.Database(url=env.db_url),
        app_databases=app_databases_of_env(),
    )
    # guarantee: O02p
    assert isinstance(created, perennial.Ok), created
    return created.value


async def _until_worker_live(env: LiveEnv) -> None:
    """Waits until one live worker shows in `ops.health()`."""
    async with _producer(env) as app:
        deadline = time.monotonic() + 30.0
        last: object = None
        while time.monotonic() < deadline:
            health = await app.ops.health()
            if isinstance(health, perennial.Found) and len(health.value.workers) >= 1:
                return
            last = health
            await asyncio.sleep(0.2)
        raise AssertionError(f'the worker did not show in ops.health() within 30 s: {last}')


async def _wait_for_worker(env: LiveEnv) -> None:
    """Waits for the worker, then runs one task and one workflow: a new worker opens the id ranges of today with the
    first runs, and a call in a caller transaction needs an open range."""
    async with _producer(env) as app:
        await _until_worker_live(env)
        warm = Effect(label='warm-up', marker_dir=str(env.marker_dir))
        sent = await _until_written(lambda: app.send(tx_effect, warm))
        started = await _until_written(lambda: app.start(tx_flow, warm))
        # guarantee: O04p
        assert isinstance(sent, perennial.Sent) and isinstance(started, perennial.Started), (sent, started)
        await _completed(app, sent.run, 'warm-up')


async def _until_written[T](call: Callable[[], Awaitable[T]]) -> T:
    """Repeats a write that the core answered with a transient `ID_RANGE_NOT_OPEN`, within the answer wait."""
    deadline = time.monotonic() + _ANSWER_WAIT.total_seconds()
    outcome = await call()
    while time.monotonic() < deadline:
        raw: object = outcome
        if not isinstance(raw, (perennial.NotSent, perennial.NotStarted)):
            break
        # SAFETY: the isinstance check above proved `raw` is NotSent or NotStarted; both carry a reason.
        reason = cast('perennial.NotSent[perennial.Reason] | perennial.NotStarted[perennial.Reason]', raw).reason
        if not (
            isinstance(reason, perennial.TransientError)
            # SAFETY: the isinstance check proves the reason is a TransientError; its code is a TransientCode.
            and cast('perennial.TransientError[perennial.TransientCode]', reason).code
            is perennial.TransientCode.ID_RANGE_NOT_OPEN
        ):
            break
        await asyncio.sleep(0.2)
        outcome = await call()
    return outcome


async def _install_outbox(env: LiveEnv) -> None:
    """Installs the outbox table of the fresh app database with the one Perennial call."""
    async with _producer(env) as app:
        outcome = await app.ops.install_outbox(APP_DATABASE_NAME)
    assert isinstance(outcome, perennial.OutboxInstalled), outcome


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_install_outbox_on_a_fresh_app_database_is_idempotent_and_refuses_an_old_table(live_env: LiveEnv) -> None:
    """The install call creates the outbox table and its queue index on a fresh app database, reports the current
    table on the second call, refuses an old table with the action to take, and refuses a name it does not declare."""
    app_admin_url, app_db_name, app_db_url = create_temp_database()
    try:
        created = perennial.AsyncPerennial.create(
            DEFINITIONS,
            database=perennial.Database(url=live_env.db_url),
            app_databases=(
                perennial.AppDatabase(
                    APP_DATABASE_NAME, url=app_db_url, relay_wake=perennial.RelayWake.poll(timedelta(milliseconds=100))
                ),
            ),
        )
        assert isinstance(created, perennial.Ok), created
        async with created.value as app:
            first = await app.ops.install_outbox(APP_DATABASE_NAME)
            assert isinstance(first, perennial.OutboxInstalled), first
            assert _count(app_db_url, 'SELECT count(*) FROM public.perennial_app_outbox', ()) == 0
            second = await app.ops.install_outbox(APP_DATABASE_NAME)
            assert isinstance(second, perennial.OutboxAlreadyCurrent), second

            unknown = await app.ops.install_outbox('not_declared')
            assert isinstance(unknown, perennial.OutboxNotInstalled), unknown
            assert isinstance(unknown.reason, perennial.InvalidCall) and unknown.reason.code is perennial.InvalidCallCode.APP_DATABASE_NOT_IN_CONFIG, unknown

            with psycopg.connect(app_db_url, autocommit=True) as conn:
                conn.execute('UPDATE public.perennial_app_outbox_owner SET installation_id = gen_random_uuid()')
            foreign = await app.ops.install_outbox(APP_DATABASE_NAME)
            assert isinstance(foreign, perennial.OutboxNotInstalled), foreign
            assert (
                isinstance(foreign.reason, perennial.DeployError)
                and foreign.reason.code is perennial.DeployCode.APP_DATABASE_OUTBOX_OF_ANOTHER_INSTALLATION
            ), foreign

            with psycopg.connect(app_db_url, autocommit=True) as conn:
                conn.execute('DROP TABLE public.perennial_app_outbox')
                conn.execute('CREATE TABLE public.perennial_app_outbox (command_id uuid PRIMARY KEY, kind smallint NOT NULL)')
            old = await app.ops.install_outbox(APP_DATABASE_NAME)
            assert isinstance(old, perennial.OutboxNotInstalled), old
            assert isinstance(old.reason, perennial.DeployError) and old.reason.code is perennial.DeployCode.APP_DATABASE_OUTBOX_SCHEMA_OLD, old
            assert 'pre-1.0' in old.reason.detail and 'drop' in old.reason.detail and 'install_outbox' in old.reason.detail, old.reason.detail
    finally:
        drop_temp_database(app_admin_url, app_db_name)


def _refused_calls_file(env: LiveEnv) -> pathlib.Path:
    """The file where the notice handler of the worker writes one line for each refused held call."""
    return env.marker_dir.parent / 'refused-calls.log'


async def _refused_calls_on_the_health_page(app: perennial.AsyncPerennial) -> Counter[tuple[object, object]]:
    """The refused held calls that the health route of the web UI counts, by kind and code."""
    status, _, body = await asgi_get(app.ops.web_ui(access=perennial.WebAccess.open_to_every_caller(hosts=['localhost']), allow_commands=False), '/api/health')
    # 503 has the same body: a check fails, which is no matter of the counts.
    assert status in (200, 503), body[:500]
    refused = json_object(json_object(json.loads(body))['refused_held_calls'])
    counts = [json_object(item) for item in json_list(refused['by_code'])]
    return Counter({(count['kind'], count['code']): int(str(count['calls'])) for count in counts})


async def _refused_call_lines(env: LiveEnv, call_id: str) -> list[str]:
    """The lines of the notice handler that name the call `call_id`, once there is one, within the answer wait."""
    deadline = time.monotonic() + _ANSWER_WAIT.total_seconds()
    path = _refused_calls_file(env)
    while True:
        text = path.read_text(encoding='utf-8') if path.exists() else ''
        lines = [line for line in text.splitlines() if line.startswith(call_id)]
        if lines or time.monotonic() >= deadline:
            return lines
        await asyncio.sleep(0.1)


@pytest.fixture(scope='module')
def live_env(tmp_path_factory: pytest.TempPathFactory) -> Iterator[LiveEnv]:
    admin_url, db_name, db_url = create_temp_database()
    app_admin_url, app_db_name, app_db_url = create_temp_database()
    folder = tmp_path_factory.mktemp('caller_tx_live')
    marker_dir = folder / 'markers'
    marker_dir.mkdir()
    env = LiveEnv(db_url=db_url, app_db_url=app_db_url, marker_dir=marker_dir)
    # A worker without an app database installs the Perennial schema, so the application installs the outbox table
    # before the worker that serves the app database starts.
    with _worker_process(
        'tests.e2e.caller_tx_apps:caller_tx_app',
        {'DATABASE_URL': db_url, 'PERENNIAL_APP_DATABASE_URL': ''},
        folder / 'schema-worker.log',
    ):
        asyncio.run(_until_worker_live(env))
    asyncio.run(_install_outbox(env))
    try:
        with _worker_process(
            'tests.e2e.caller_tx_apps:caller_tx_app',
            {
                'DATABASE_URL': db_url,
                'PERENNIAL_APP_DATABASE_URL': app_db_url,
                'PERENNIAL_REFUSED_CALLS_FILE': str(_refused_calls_file(env)),
            },
            folder / 'worker.log',
        ):
            asyncio.run(_wait_for_worker(env))
            yield env
    finally:
        drop_temp_database(admin_url, db_name)
        drop_temp_database(app_admin_url, app_db_name)


@contextlib.asynccontextmanager
async def _app_of(env: LiveEnv) -> AsyncGenerator[perennial.AsyncPerennial]:
    async with _producer(env) as app:
        yield app


# --- Reading the world: markers, runs, outbox rows


def _markers(env: LiveEnv, label: str) -> list[str]:
    return sorted(path.name for path in env.marker_dir.glob(f'{label}.*'))


def _count(url: str, sql: LiteralString, params: tuple[object, ...]) -> int:
    with psycopg.connect(url) as conn:
        row = conn.execute(sql, params).fetchone()
    assert row is not None
    return int(row[0])


async def _run_exists(app: perennial.AsyncPerennial, run: perennial.AnyRunRef) -> bool:
    return isinstance(await app.state(run), perennial.Found)


def _run_exists_blocking(app: perennial.Perennial, run: perennial.AnyRunRef) -> bool:
    return isinstance(app.state(run), perennial.Found)


def _outbox_rows(env: LiveEnv) -> int:
    return _count(env.app_db_url, 'SELECT count(*) FROM public.perennial_app_outbox', ())


async def _eventually[T](read: Callable[[], Awaitable[T]], done: Callable[[T], bool], what: str) -> T:
    """Reads until `done`, within the answer wait. The last value is in the failure."""
    deadline = time.monotonic() + _ANSWER_WAIT.total_seconds()
    value = await read()
    while not done(value):
        if time.monotonic() > deadline:
            raise AssertionError(f'{what}: still {value!r} after {_ANSWER_WAIT}')
        await asyncio.sleep(0.2)
        value = await read()
    return value


_PENDING = (perennial.CallNotCommittedYet, perennial.CallNotYetApplied)

type _CallerTransaction = perennial.AsyncCallerTransaction[psycopg.AsyncConnection[TupleRow]] | perennial.AsyncOutboxTransaction[psycopg.AsyncConnection[TupleRow]]
"""The transaction object that `app.transaction(conn)` or `app.transaction(conn, database=...)` gives for a psycopg connection."""


def _database_state(env: LiveEnv) -> str:
    """The held commands and the sessions of the Perennial database, for the message of a held call that was not applied."""
    with psycopg.connect(env.db_url, autocommit=True) as conn:
        commands = conn.execute(
            'SELECT command_id, kind, state, queued_at FROM perennial.perennial_caller_commands ORDER BY queued_at'
        ).fetchall()
        sessions = conn.execute(
            'SELECT pid, state, wait_event_type, wait_event, left(query, 120) FROM pg_stat_activity '
            'WHERE datname = current_database() AND pid <> pg_backend_pid()'
        ).fetchall()
    return f'held commands: {commands}; sessions: {sessions}'


async def _answer_of(
    app: perennial.AsyncPerennial, call: perennial.HeldCall, env: LiveEnv | None = None
) -> _HeldAnswer:
    """The answer of a held call, once Perennial applied it."""

    async def read() -> _HeldAnswer:
        # SAFETY: callers pass a held call of a held verb; `AnyHeldCall` is its stored and decoded form.
        result = await app.held_answer(cast('perennial.AnyHeldCall', call))
        # SAFETY: the held-call answer is one of the shapes in `_HeldAnswer`; each caller narrows it by `isinstance`.
        return cast('_HeldAnswer', result)

    try:
        return await _eventually(
            read,
            lambda answer: not isinstance(answer, _PENDING),
            f'held_answer of {call!r}',
        )
    except AssertionError as failure:
        if env is None:
            raise
        raise AssertionError(f'{failure}; {_database_state(env)}') from failure


async def _completed(app: perennial.AsyncPerennial, run: perennial.AnyRunRef, expected: object) -> None:  # SAFETY: `expected` is a value of any type (an outcome, a read or a record of the scenario); the function checks its type before it reads it
    ended = await app.wait(run, max_wait=_RUN_WAIT)
    assert isinstance(ended, perennial.Completed), ended
    # SAFETY: the check above proves the outcome is Completed; its value has the run output type.
    assert cast('perennial.Completed[object]', ended).value == expected, ended


async def _not_found(app: perennial.AsyncPerennial, run: perennial.AnyRunRef) -> None:
    state = await app.state(run)
    assert isinstance(state, perennial.NotRead), state
    assert isinstance(state.reason, (perennial.RunNotFound, perennial.RunNotFoundMayStillCommit)), state


# --- Opening a transaction of the caller on each driver


@dataclass(frozen=True)
class Form:
    """A caller transaction form: the Perennial database, or the outbox of the app database."""

    name: str
    database: str | None

    def url_of(self, env: LiveEnv) -> str:
        return env.db_url if self.database is None else env.app_db_url


PERENNIAL_FORM = Form('perennial', None)
OUTBOX_FORM = Form('outbox', APP_DATABASE_NAME)
FORMS = (PERENNIAL_FORM, OUTBOX_FORM)


async def _in_psycopg_transaction[T](
    app: perennial.AsyncPerennial,
    env: LiveEnv,
    form: Form,
    commit: bool,
    call: Callable[[_CallerTransaction], Awaitable[T]],
) -> T:
    """Runs `call` with the caller transaction of an async psycopg connection, then commits or rolls back."""
    outcome: list[T] = []
    async with await psycopg.AsyncConnection.connect(form.url_of(env)) as conn:
        async with conn.transaction():
            tx = app.transaction(conn) if form.database is None else app.transaction(conn, database=form.database)
            outcome.append(await call(tx))
            if not commit:
                raise psycopg.Rollback()  # the transaction block rolls back and ends without an error
    return outcome[0]


# --- The verbs


def _effect(env: LiveEnv, label: str) -> Effect:
    return Effect(label=label, marker_dir=str(env.marker_dir))


def _key(label: str) -> perennial.Once:
    return perennial.Once(f'key-{label}', keep=timedelta(days=1))


async def _after_commit_task_send(
    app: perennial.AsyncPerennial,
    env: LiveEnv,
    label: str,
    outcome: _TaskSendOutcome,
    *,
    keyed: bool,
    form: Form,
) -> None:
    """A committed send: one run that ends with its label, one marker, and a held call answers `Sent`."""
    if isinstance(outcome, perennial.SentOnCommit):
        assert form is PERENNIAL_FORM and not keyed
        run = outcome.run
    else:
        assert isinstance(outcome, perennial.SendHeld), outcome
        assert isinstance(outcome.call, perennial.HeldKeyedSend if keyed else perennial.HeldSend), outcome.call
        answer = await _answer_of(app, outcome.call, env)
        assert isinstance(answer, perennial.Sent), answer
        assert answer.run.id == outcome.run.id
        assert answer.run.task_name == tx_effect.name
        run = answer.run
    await _completed(app, run, label)
    assert await _run_exists(app, run)
    assert len(_markers(env, label)) == 1, _markers(env, label)


async def _after_rollback_task_send(
    app: perennial.AsyncPerennial,
    env: LiveEnv,
    label: str,
    outcome: perennial.SendHeld[perennial.AnyTaskRunRef] | perennial.SentOnCommit[perennial.AnyTaskRunRef],
    form: Form,
) -> None:
    run = outcome.run
    assert not await _run_exists(app, run)
    await _not_found(app, run)
    if form is OUTBOX_FORM:
        assert _outbox_rows(env) == 0
    if isinstance(outcome, perennial.SendHeld):
        answer = await app.held_answer(outcome.call)
        assert isinstance(answer, (perennial.CallNotCommitted, perennial.CallNotCommittedYet)), answer
    assert _markers(env, label) == []


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('form', FORMS, ids=lambda form: form.name)
@pytest.mark.parametrize('keyed', [False, True], ids=['unkeyed', 'keyed'])
async def test_send_in_a_caller_transaction(live_env: LiveEnv, form: Form, keyed: bool) -> None:
    """A committed send runs once and a rolled back send never exists, unkeyed and keyed, on both forms."""
    async with _app_of(live_env) as app:
        for commit in (True, False):
            label = f'send-{form.name}-{"keyed" if keyed else "unkeyed"}-{"commit" if commit else "rollback"}'
            data = _effect(live_env, label)

            async def call(tx: _CallerTransaction, data: Effect = data, label: str = label) -> _TaskSendOutcome:
                if keyed:
                    return await tx.after_commit.send_keyed(tx_effect, data, key=_key(label))
                return await unkeyed_calls(tx).send(tx_effect, data)

            outcome = await _in_psycopg_transaction(app, live_env, form, commit, call)
            if commit:
                await _after_commit_task_send(app, live_env, label, outcome, keyed=keyed, form=form)
            else:
                # SAFETY: the rollback outcome is one of the two outcome types of the send in a caller transaction
                typed_outcome = cast('perennial.SendHeld[perennial.AnyTaskRunRef] | perennial.SentOnCommit[perennial.AnyTaskRunRef]', outcome)
                await _after_rollback_task_send(app, live_env, label, typed_outcome, form)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_keyed_send_in_two_transactions_runs_once(live_env: LiveEnv) -> None:
    """The same key and input in two committed transactions give one run; the second answer is `AlreadySent`."""
    label = 'send-keyed-twice'
    data = _effect(live_env, label)
    async with _app_of(live_env) as app:
        first = await _in_psycopg_transaction(
            app, live_env, PERENNIAL_FORM, True, lambda tx: tx.after_commit.send_keyed(tx_effect, data, key=_key(label))
        )
        assert isinstance(first, perennial.SendHeld), first
        first_answer = await _answer_of(app, first.call, live_env)
        assert isinstance(first_answer, perennial.Sent), first_answer
        second = await _in_psycopg_transaction(
            app, live_env, PERENNIAL_FORM, True, lambda tx: tx.after_commit.send_keyed(tx_effect, data, key=_key(label))
        )
        assert isinstance(second, perennial.SendHeld), second
        second_answer = await _answer_of(app, second.call, live_env)
        assert isinstance(second_answer, perennial.AlreadySent), second_answer
        assert second_answer.run.id == first_answer.run.id
        await _completed(app, first_answer.run, label)
        assert len(_markers(live_env, label)) == 1


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_keyed_send_with_another_input_answers_a_key_conflict(live_env: LiveEnv) -> None:
    """The apply of a held keyed send whose key names a run of another input answers `KeyConflict` with that run."""
    label = 'send-key-conflict'
    async with _app_of(live_env) as app:
        first = await _in_psycopg_transaction(
            app, live_env, PERENNIAL_FORM, True, lambda tx: tx.after_commit.send_keyed(tx_effect, _effect(live_env, label), key=_key(label))
        )
        assert isinstance(first, perennial.SendHeld), first
        first_answer = await _answer_of(app, first.call, live_env)
        assert isinstance(first_answer, perennial.Sent), first_answer
        other = _effect(live_env, f'{label}-other')
        second = await _in_psycopg_transaction(
            app, live_env, PERENNIAL_FORM, True, lambda tx: tx.after_commit.send_keyed(tx_effect, other, key=_key(label))
        )
        assert isinstance(second, perennial.SendHeld), second
        answer = await _answer_of(app, second.call, live_env)
        assert isinstance(answer, perennial.KeyConflict), answer
        assert answer.run.id == first_answer.run.id
        assert _markers(live_env, f'{label}-other') == []


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('form', FORMS, ids=lambda form: form.name)
async def test_a_refused_held_call_reaches_the_notice_handler_once(live_env: LiveEnv, form: Form) -> None:
    """A held send, batch and signal that Perennial refuses each give `on_notice` one `HeldCallRefusedEvent` with the id
    of the held call. The id is the same on the call that `HeldCall.parse` reads back. An applied call gives none.
    The health route of the web UI counts the three refused calls, each with the kind of its code."""
    label = f'send-refused-notice-{form.name}'
    other = _effect(live_env, f'{label}-other')
    async with _app_of(live_env) as app:
        counted_before = await _refused_calls_on_the_health_page(app)
        ended = await _start_waiting_flow(app, live_env, label)
        released = await app.signal(ended, GoSignal(note=label), match_key=label)
        assert isinstance(released, perennial.Signaled), released
        await _completed(app, ended, label)

        applied = await _in_psycopg_transaction(
            app, live_env, form, True, lambda tx: tx.after_commit.send_keyed(tx_effect, _effect(live_env, label), key=_key(label))
        )
        assert isinstance(applied, perennial.SendHeld), applied
        applied_answer = await _answer_of(app, applied.call, live_env)
        assert isinstance(applied_answer, perennial.Sent), applied_answer

        send = await _in_psycopg_transaction(
            app, live_env, form, True, lambda tx: tx.after_commit.send_keyed(tx_effect, other, key=_key(label))
        )
        batch = await _in_psycopg_transaction(
            app,
            live_env,
            form,
            True,
            lambda tx: tx.after_commit.send_batch_keyed(
                tx_effect,
                [perennial.KeyedSendItem(other, key=_key(f'{label}-free')), perennial.KeyedSendItem(other, key=_key(label))],
            ),
        )
        signal_held = await _in_psycopg_transaction(
            app, live_env, form, True, lambda tx: tx.after_commit.signal(ended, GoSignal(note='late'), match_key=label)
        )
        assert isinstance(send, perennial.SendHeld), send
        assert isinstance(batch, perennial.SendBatchHeld), batch
        assert isinstance(signal_held, perennial.SignalHeld), signal_held

        task = perennial.HeldCallTask(name=tx_effect.name)
        flow = perennial.HeldCallWorkflowOfAnyVersion(name=tx_wait.name)
        expected: tuple[tuple[perennial.HeldCall, str], ...] = (
            (send.call, f'{send.run.id!r} SEND {task!r} None KEY_CONFLICT'),
            (batch.call, f'{perennial.HeldCallRunsOfBatch()!r} SEND_BATCH {task!r} 1 KEY_CONFLICT'),
            (signal_held.call, f'{ended.id!r} SIGNAL {flow!r} None RUN_ALREADY_ENDED'),
        )
        for call, facts in expected:
            _ = await _answer_of(app, call, live_env)
            assert await _refused_call_lines(live_env, str(call.id)) == [f'{call.id} {facts}']
            parsed = perennial.HeldCall.parse(call.to_text())
            assert isinstance(parsed, perennial.Ok) and parsed.value.id == call.id, parsed
        written = _refused_calls_file(live_env).read_text(encoding='utf-8')
        assert str(applied.call.id) not in written, written
        refused_here = Counter({('REASON', 'KEY_CONFLICT'): 2, ('REASON', 'RUN_ALREADY_ENDED'): 1})
        assert await _refused_calls_on_the_health_page(app) - counted_before == refused_here


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('form', FORMS, ids=lambda form: form.name)
@pytest.mark.parametrize('keyed', [False, True], ids=['unkeyed', 'keyed'])
async def test_send_batch_in_a_caller_transaction(live_env: LiveEnv, form: Form, keyed: bool) -> None:
    """A committed batch runs each item once; a rolled back batch leaves no run."""
    async with _app_of(live_env) as app:
        for commit in (True, False):
            base = f'batch-{form.name}-{"keyed" if keyed else "unkeyed"}-{"commit" if commit else "rollback"}'
            labels = [f'{base}-{i}' for i in range(3)]

            async def call(tx: _CallerTransaction, labels: list[str] = labels) -> _TaskSendBatchOutcome:
                if keyed:
                    items = [
                        perennial.KeyedSendItem(_effect(live_env, label), key=_key(label)) for label in labels
                    ]
                    return await tx.after_commit.send_batch_keyed(tx_effect, items)
                return await unkeyed_calls(tx).send_batch(tx_effect, [perennial.SendItem(_effect(live_env, label)) for label in labels])

            outcome = await _in_psycopg_transaction(app, live_env, form, commit, call)
            if isinstance(outcome, perennial.BatchSentOnCommit):
                assert form is PERENNIAL_FORM and not keyed
                refs = outcome.runs
            else:
                assert isinstance(outcome, perennial.SendBatchHeld), outcome
                assert isinstance(outcome.call, perennial.HeldKeyedBatchSend if keyed else perennial.HeldBatchSend)
                if commit:
                    answer = await _answer_of(app, outcome.call, live_env)
                    assert isinstance(answer, perennial.KeyedBatchSent if keyed else perennial.BatchSent), answer
                    assert [sent.run.id for sent in answer.answers] == [run.id for run in outcome.runs]
                    assert all(isinstance(sent, perennial.Sent) for sent in answer.answers)
                    refs = tuple(sent.run for sent in answer.answers)
                else:
                    refs = outcome.runs
            for label, run in zip(labels, refs, strict=True):
                if commit:
                    await _completed(app, run, label)
                    assert await _run_exists(app, run)
                    assert len(_markers(live_env, label)) == 1
                else:
                    assert not await _run_exists(app, run)
                    assert _markers(live_env, label) == []
            if not commit and form is OUTBOX_FORM:
                assert _outbox_rows(live_env) == 0


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('form', FORMS, ids=lambda form: form.name)
@pytest.mark.parametrize('graph', [False, True], ids=['durable', 'graph'])
@pytest.mark.parametrize('keyed', [False, True], ids=['unkeyed', 'keyed'])
async def test_start_in_a_caller_transaction(live_env: LiveEnv, form: Form, keyed: bool, graph: bool) -> None:
    """A committed start runs its workflow once (a durable function or a graph); a rolled back start never exists."""
    async with _app_of(live_env) as app:
        for commit in (True, False):
            label = f'start-{form.name}-{"graph" if graph else "durable"}-{"keyed" if keyed else "unkeyed"}-{"commit" if commit else "rollback"}'
            data = _effect(live_env, label)

            async def call(tx: _CallerTransaction, data: Effect = data, label: str = label) -> _StartOutcome:
                if graph:
                    if keyed:
                        return await tx.after_commit.start_keyed(tx_graph, data, key=_key(label))
                    return await unkeyed_calls(tx).start(tx_graph, data)
                if keyed:
                    return await tx.after_commit.start_keyed(tx_flow, data, key=_key(label))
                return await unkeyed_calls(tx).start(tx_flow, data)

            outcome = await _in_psycopg_transaction(app, live_env, form, commit, call)
            assert isinstance(outcome, (perennial.StartedOnCommit, perennial.StartHeld)), outcome
            run: perennial.AnyWorkflowRunRef = outcome.run
            if isinstance(outcome, perennial.StartedOnCommit):
                assert form is PERENNIAL_FORM and not keyed
                # The commit alone decides whether the run exists: no relay applies the start.
                assert await _run_exists(app, run) is commit
            else:
                assert form is OUTBOX_FORM or keyed
                assert isinstance(outcome.call, perennial.HeldKeyedStart if keyed else perennial.HeldStart), outcome.call
                if commit:
                    answer = await _answer_of(app, outcome.call, live_env)
                    assert isinstance(answer, perennial.Started), answer
                    assert answer.run.id == run.id
                    run = answer.run
            assert run.workflow_name == (tx_graph if graph else tx_flow).name
            assert isinstance(run, perennial.GraphRunRef if graph else perennial.DurableRunRef), run
            if commit:
                await _completed(app, run, label)
                assert await _run_exists(app, run)
                assert len(_markers(live_env, label)) == 1
            else:
                assert not await _run_exists(app, run)
                await _not_found(app, run)
                assert _markers(live_env, label) == []
                if form is OUTBOX_FORM:
                    assert _outbox_rows(live_env) == 0


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('form', FORMS, ids=lambda form: form.name)
@pytest.mark.parametrize('keyed', [False, True], ids=['unkeyed', 'keyed'])
async def test_start_batch_in_a_caller_transaction(live_env: LiveEnv, form: Form, keyed: bool) -> None:
    """A committed start batch runs each workflow once; a rolled back one leaves none."""
    async with _app_of(live_env) as app:
        for commit in (True, False):
            base = f'startbatch-{form.name}-{"keyed" if keyed else "unkeyed"}-{"commit" if commit else "rollback"}'
            labels = [f'{base}-{i}' for i in range(2)]

            async def call(tx: _CallerTransaction, labels: list[str] = labels) -> _StartBatchOutcome:
                if keyed:
                    items = [perennial.KeyedStartItem(_effect(live_env, label), key=_key(label)) for label in labels]
                    return await tx.after_commit.start_batch_keyed(tx_flow, items)
                return await unkeyed_calls(tx).start_batch(tx_flow, [perennial.StartItem(_effect(live_env, label)) for label in labels])

            outcome = await _in_psycopg_transaction(app, live_env, form, commit, call)
            assert isinstance(outcome, (perennial.BatchStartedOnCommit, perennial.StartBatchHeld)), outcome
            if isinstance(outcome, perennial.BatchStartedOnCommit):
                assert form is PERENNIAL_FORM and not keyed
                # The commit alone decides whether the runs exist: no relay applies the batch.
                assert [await _run_exists(app, run) for run in outcome.runs] == [commit] * len(labels)
            else:
                assert form is OUTBOX_FORM or keyed
                assert isinstance(outcome.call, perennial.HeldKeyedBatchStart if keyed else perennial.HeldBatchStart)
                if commit:
                    answer = await _answer_of(app, outcome.call, live_env)
                    assert isinstance(answer, perennial.KeyedBatchStarted if keyed else perennial.BatchStarted), answer
                    assert [started.run.id for started in answer.answers] == [run.id for run in outcome.runs]
            for label, run in zip(labels, outcome.runs, strict=True):
                if commit:
                    await _completed(app, run, label)
                    assert len(_markers(live_env, label)) == 1
                else:
                    assert not await _run_exists(app, run)
                    assert _markers(live_env, label) == []


async def _start_waiting_flow(app: perennial.AsyncPerennial, env: LiveEnv, label: str) -> perennial.AnyDurableRunRef:
    """A durable function that waits for a `GoSignal` of the match key `label`."""
    started = await app.start(tx_wait, _effect(env, label))
    assert isinstance(started, perennial.Started), started
    await _eventually(
        lambda: _async_value(len(_markers(env, label))),
        lambda count: count == 1,
        f'the waiting flow {label} did not start',
    )
    return started.run


async def _async_value[T](value: T) -> T:
    return value


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('form', FORMS, ids=lambda form: form.name)
async def test_signal_in_a_caller_transaction(live_env: LiveEnv, form: Form) -> None:
    """A committed signal reaches its waiting run once; a rolled back signal never arrives."""
    async with _app_of(live_env) as app:
        for commit in (True, False):
            label = f'signal-{form.name}-{"commit" if commit else "rollback"}'
            run = await _start_waiting_flow(app, live_env, label)
            payload = GoSignal(note=f'note-{label}')

            held = await _in_psycopg_transaction(
                app, live_env, form, commit, lambda tx: tx.after_commit.signal(run, payload, match_key=label)
            )
            assert isinstance(held, perennial.SignalHeld), held
            assert isinstance(held.call, perennial.HeldSignal), held.call
            if commit:
                answer = await _answer_of(app, held.call, live_env)
                assert isinstance(answer, perennial.Signaled), answer
                await _completed(app, run, f'note-{label}')
            else:
                answer = await app.held_answer(held.call)
                assert isinstance(answer, (perennial.CallNotCommitted, perennial.CallNotCommittedYet)), answer
                state = await app.state(run)
                assert isinstance(state, perennial.Found) and not isinstance(state.value.state, perennial.RunEnded), state
                if form is OUTBOX_FORM:
                    assert _outbox_rows(live_env) == 0
                released = await app.signal(run, payload, match_key=label)
                assert isinstance(released, perennial.Signaled), released
                await _completed(app, run, f'note-{label}')


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('form', FORMS, ids=lambda form: form.name)
async def test_signal_or_start_in_a_caller_transaction(live_env: LiveEnv, form: Form) -> None:
    """The first committed call starts the workflow with the signal; the second signals the open run; a rollback does neither."""
    async with _app_of(live_env) as app:
        rolled = f'sos-{form.name}-rollback'
        held = await _in_psycopg_transaction(
            app,
            live_env,
            form,
            False,
            lambda tx: tx.after_commit.signal_or_start(
                tx_wait, _effect(live_env, rolled), GoSignal(note='never'), key=_key(rolled), match_key=rolled
            ),
        )
        assert isinstance(held, perennial.SignalOrStartHeld), held
        assert not await _run_exists(app, held.run)
        assert _markers(live_env, rolled) == []

        label = f'sos-{form.name}-commit'
        data = _effect(live_env, label)
        first = await _in_psycopg_transaction(
            app,
            live_env,
            form,
            True,
            lambda tx: tx.after_commit.signal_or_start(tx_wait, data, GoSignal(note=f'note-{label}'), key=_key(label), match_key=label),
        )
        assert isinstance(first, perennial.SignalOrStartHeld), first
        assert isinstance(first.call, perennial.HeldSignalOrStart), first.call
        started = await _answer_of(app, first.call, live_env)
        assert isinstance(started, perennial.StartedWithSignal), started
        assert started.run.id == first.run.id
        await _completed(app, started.run, f'note-{label}')
        assert len(_markers(live_env, label)) == 1


async def _applied_after(
    app: perennial.AsyncPerennial, call: perennial.HeldCall, committed_at: float
) -> tuple[_HeldAnswer, float]:
    """The answer of a held call once applied, and the seconds from `committed_at` to the read that saw it."""

    async def read() -> _HeldAnswer:
        # SAFETY: `call` is a held call of a held verb; `AnyHeldCall` is its stored and decoded form.
        result = await app.held_answer(cast('perennial.AnyHeldCall', call))
        # SAFETY: the held-call answer is one of the shapes in `_HeldAnswer`; each caller narrows it by `isinstance`.
        return cast('_HeldAnswer', result)

    answer = await read()
    while isinstance(answer, _PENDING):
        waited = time.monotonic() - committed_at
        assert waited < _ANSWER_WAIT.total_seconds(), f'still {answer!r} {waited:.1f} s after the commit'
        await asyncio.sleep(_APPLY_POLL_PAUSE.total_seconds())
        answer = await read()
    return answer, time.monotonic() - committed_at


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_held_signal_or_start_is_applied_at_the_relay_notice_that_its_commit_sends(live_env: LiveEnv) -> None:
    """Round after round, the commit of a caller's transaction sends the relay notice of its held `signal_or_start`, the
    worker applies the call at that notice (well before the claim poll and the recovery turn), the durable function
    starts with the signal and completes with its note, and the worker process stays up."""
    async with _app_of(live_env) as app:
        for round_number in range(3):
            label = f'sos-notice-{round_number}'
            data = _effect(live_env, label)
            note = GoSignal(note=f'note-{label}')
            held = await _in_psycopg_transaction(
                app,
                live_env,
                PERENNIAL_FORM,
                True,
                lambda tx, data=data, note=note, label=label: tx.after_commit.signal_or_start(
                    tx_wait, data, note, key=_key(label), match_key=label
                ),
            )
            committed_at = time.monotonic()
            assert isinstance(held, perennial.SignalOrStartHeld), held
            started, applied_after = await _applied_after(app, held.call, committed_at)
            assert isinstance(started, perennial.StartedWithSignal), started
            assert applied_after < _NOTICE_APPLY_BOUND.total_seconds(), (
                f'round {round_number}: applied {applied_after:.2f} s after the commit; the relay notice of the commit '
                f'applies it within {_NOTICE_APPLY_BOUND} (claim poll {_CLAIM_POLL}, recovery turn 30 s); '
                f'{_database_state(live_env)}'
            )
            await _completed(app, started.run, f'note-{label}')


async def _until_owed_notices_sent(env: LiveEnv) -> None:
    """Waits until the outbox of owed notices is empty: the drain that the commit watch of the client pokes sent them."""
    deadline = time.monotonic() + _ANSWER_WAIT.total_seconds()
    owed = _count(env.db_url, 'SELECT count(*) FROM perennial.perennial_notice_outbox', ())
    while owed != 0:
        assert time.monotonic() < deadline, f'{owed} owed notice(s) still not sent after {_ANSWER_WAIT}'
        await asyncio.sleep(0.2)
        owed = _count(env.db_url, 'SELECT count(*) FROM perennial.perennial_notice_outbox', ())


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_held_start_committed_while_no_worker_runs_is_applied_when_the_next_worker_starts(
    tmp_path: pathlib.Path,
) -> None:
    """A caller commits a keyed start, which is held, while no worker runs: the commit sends its relay notice, and no worker hears it. The
    next worker LISTENs after that notice, so no notice wakes its relay loop for this call; the loop passes once when
    it starts. The worker applies the start when it serves, before its first full recovery turn, and the run completes
    once."""
    admin_url, db_name, db_url = create_temp_database()
    app_admin_url, app_db_name, app_db_url = create_temp_database()
    marker_dir = tmp_path / 'markers'
    marker_dir.mkdir()
    env = LiveEnv(db_url=db_url, app_db_url=app_db_url, marker_dir=marker_dir)
    worker_env = {'DATABASE_URL': db_url, 'PERENNIAL_APP_DATABASE_URL': app_db_url}
    try:
        with _worker_process(
            'tests.e2e.caller_tx_apps:caller_tx_app',
            {'DATABASE_URL': db_url, 'PERENNIAL_APP_DATABASE_URL': ''},
            tmp_path / 'schema-worker.log',
        ):
            await _until_worker_live(env)
        await _install_outbox(env)
        with _worker_process('tests.e2e.caller_tx_apps:caller_tx_app', worker_env, tmp_path / 'first-worker.log'):
            await _wait_for_worker(env)
        async with _app_of(env) as app:
            label = 'start-held-while-no-worker-runs'
            held = await _in_psycopg_transaction(
                app,
                env,
                PERENNIAL_FORM,
                True,
                lambda tx: tx.after_commit.start_keyed(tx_flow, _effect(env, label), key=_key(label)),
            )
            assert isinstance(held, perennial.StartHeld), held
            await _until_owed_notices_sent(env)
            assert isinstance(await app.held_answer(held.call), perennial.CallNotYetApplied)

            worker_started_at = time.monotonic()
            with _worker_process('tests.e2e.caller_tx_apps:caller_tx_app', worker_env, tmp_path / 'second-worker.log'):
                answer = await app.held_answer(held.call)
                while isinstance(answer, _PENDING):
                    waited = time.monotonic() - worker_started_at
                    assert waited < _RECOVERY_CHECK_INTERVAL.total_seconds(), (
                        f'still {answer!r} {waited:.1f} s after the start of the next worker; its relay loop passes '
                        f'when it serves, and its first full recovery turn comes {_RECOVERY_CHECK_INTERVAL} after that; '
                        f'{_database_state(env)}'
                    )
                    await asyncio.sleep(_APPLY_POLL_PAUSE.total_seconds())
                    answer = await app.held_answer(held.call)
                assert isinstance(answer, perennial.Started), answer
                assert answer.run.id == held.run.id
                await _completed(app, answer.run, label)
            assert len(_markers(env, label)) == 1
    finally:
        drop_temp_database(admin_url, db_name)
        drop_temp_database(app_admin_url, app_db_name)


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('form', FORMS, ids=lambda form: form.name)
@pytest.mark.parametrize('keyed', [False, True], ids=['unkeyed', 'keyed'])
@pytest.mark.parametrize('workflow', [False, True], ids=['task', 'workflow'])
async def test_rerun_in_a_caller_transaction(live_env: LiveEnv, form: Form, keyed: bool, workflow: bool) -> None:
    """A committed rerun makes one new run of a failed source; a rolled back rerun makes none."""
    async with _app_of(live_env) as app:
        for commit in (True, False):
            label = f'rerun-{form.name}-{"workflow" if workflow else "task"}-{"keyed" if keyed else "unkeyed"}-{"commit" if commit else "rollback"}'
            data = _effect(live_env, label)
            source: perennial.AnyRunRef
            if workflow:
                started = await app.start(tx_flow_fail, data)
                assert isinstance(started, perennial.Started), started
                source = started.run
            else:
                sent = await app.send(tx_fail, data)
                assert isinstance(sent, perennial.Sent), sent
                source = sent.run
            ended = await app.wait(source, max_wait=_RUN_WAIT)
            assert isinstance(ended, TxFailure) and ended.reason == label, ended
            before = len(_markers(live_env, label))
            assert before == 1

            async def call(
                tx: _CallerTransaction, source: perennial.AnyRunRef = source, label: str = label
            ) -> _RerunOutcome:
                if keyed:
                    return await tx.after_commit.rerun_keyed(source, reason='again', key=_key(label))
                return await unkeyed_calls(tx).rerun(source, reason='again')

            outcome = await _in_psycopg_transaction(app, live_env, form, commit, call)
            if isinstance(outcome, perennial.RerunOnCommit):
                assert form is PERENNIAL_FORM and not keyed
                new_run = outcome.run
            else:
                assert isinstance(outcome, perennial.RerunHeld), outcome
                assert isinstance(outcome.call, perennial.HeldKeyedRerun if keyed else perennial.HeldRerun)
                new_run = outcome.run
                if commit:
                    answer = await _answer_of(app, outcome.call, live_env)
                    assert isinstance(answer, perennial.Rerun), answer
                    assert answer.run.id == new_run.id
            exists = await _run_exists(app, new_run)
            if commit:
                assert exists
                again = await app.wait(new_run, max_wait=_RUN_WAIT)
                assert isinstance(again, TxFailure) and again.reason == label, again
                await _eventually(
                    lambda: _async_value(len(_markers(live_env, label))), lambda n: n == before + 1, f'markers of {label}'
                )
            else:
                assert not exists
                assert len(_markers(live_env, label)) == before
                await _not_found(app, new_run)


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('workflow', [False, True], ids=['task', 'workflow'])
async def test_id_only_rerun_in_app_outbox_transaction_locates_by_id(live_env: LiveEnv, workflow: bool) -> None:
    """An id-only run ref rerun inside an app-outbox caller transaction is held and applied by the relay."""
    async with _app_of(live_env) as app:
        label = f'rerun-outbox-by-id-{"workflow" if workflow else "task"}'
        data = _effect(live_env, label)
        if workflow:
            started = await app.start(tx_flow_fail, data)
            assert isinstance(started, perennial.Started), started
            typed_source: perennial.AnyRunRef = started.run
            source: perennial.AnyRunRef = perennial.DurableRunRef.of_id(started.run.id)
        else:
            sent = await app.send(tx_fail, data)
            assert isinstance(sent, perennial.Sent), sent
            typed_source = sent.run
            source = perennial.TaskRunRef.of_id(sent.run.id)
        ended = await app.wait(typed_source, max_wait=_RUN_WAIT)
        assert isinstance(ended, TxFailure) and ended.reason == label, ended
        before = len(_markers(live_env, label))
        assert before == 1

        async def call(tx: _CallerTransaction, source: perennial.AnyRunRef = source) -> _RerunOutcome:
            if workflow:
                # SAFETY: the workflow case made a durable run ref; `source` is that run's id-only ref.
                return await unkeyed_calls(tx).rerun(cast('perennial.AnyDurableRunRef', source), reason='id-only-outbox')
            # SAFETY: the task case made a task run ref; `source` is that run's id-only ref.
            return await unkeyed_calls(tx).rerun(cast('perennial.AnyTaskRunRef', source), reason='id-only-outbox')

        outcome = await _in_psycopg_transaction(app, live_env, OUTBOX_FORM, True, call)
        assert isinstance(outcome, perennial.RerunHeld), outcome
        assert isinstance(outcome.call, perennial.HeldRerun)
        new_run = outcome.run
        answer = await _answer_of(app, outcome.call, live_env)
        assert isinstance(answer, perennial.Rerun), answer
        assert answer.run.id == new_run.id
        if workflow:
            assert isinstance(answer.run, perennial.DurableRunRef)
            assert answer.run.workflow_name is perennial.NOT_KNOWN
        else:
            assert isinstance(answer.run, perennial.TaskRunRef)
            assert answer.run.task_name is perennial.NOT_KNOWN
        parsed = perennial.HeldCall.parse(outcome.call.to_text())
        assert isinstance(parsed, perennial.Ok) and isinstance(parsed.value, perennial.HeldRerun), parsed
        parsed_answer = await _answer_of(app, parsed.value, live_env)
        assert isinstance(parsed_answer, perennial.Rerun) and parsed_answer.run.id == new_run.id, parsed_answer
        assert await _run_exists(app, new_run)
        await _eventually(
            lambda: _async_value(len(_markers(live_env, label))), lambda n: n == before + 1, f'markers of {label}'
        )


# --- Drivers: psycopg (blocking), asyncpg, SQLAlchemy


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_asyncpg_caller_transaction_commit_and_rollback(live_env: LiveEnv) -> None:
    """Unkeyed send (written in the transaction) and keyed send (held) over an asyncpg connection."""
    # SAFETY: asyncpg has no type stubs in this environment.
    import asyncpg  # pyright: ignore[reportMissingTypeStubs] -- asyncpg has no type stubs in this environment

    async with _app_of(live_env) as app:
        for commit in (True, False):
            label = f'asyncpg-{"commit" if commit else "rollback"}'
            data = _effect(live_env, label)
            # SAFETY: asyncpg has no type stubs in this environment; the cast names the connection protocol that the runtime adapter accepts.
            conn = cast(
                '_AsyncpgConnection',
                # SAFETY: asyncpg has no type stubs in this environment.
                await asyncpg.connect(live_env.db_url),  # pyright: ignore[reportUnknownMemberType,reportUnknownVariableType] -- asyncpg has no type stubs in this environment
            )
            try:
                transaction = conn.transaction()
                await transaction.start()
                tx = app.transaction(conn)
                sent = await tx.now.send(tx_effect, data)
                held = await tx.after_commit.send_keyed(tx_effect, _effect(live_env, f'{label}-held'), key=_key(label))
                if commit:
                    await transaction.commit()
                else:
                    await transaction.rollback()
            finally:
                await conn.close()
            assert isinstance(sent, perennial.SentOnCommit), sent
            assert isinstance(held, perennial.SendHeld), held
            if commit:
                await _completed(app, sent.run, label)
                answer = await _answer_of(app, held.call, live_env)
                assert isinstance(answer, perennial.Sent), answer
                await _completed(app, answer.run, f'{label}-held')
                assert len(_markers(live_env, label)) == 1
                assert len(_markers(live_env, f'{label}-held')) == 1
            else:
                assert not await _run_exists(app, sent.run)
                assert not await _run_exists(app, held.run)
                assert _markers(live_env, label) == []


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_sqlalchemy_caller_transaction_commit_and_rollback(live_env: LiveEnv) -> None:
    """Unkeyed send (written in the transaction) and keyed send (held) over a SQLAlchemy async connection."""
    from sqlalchemy.ext.asyncio import create_async_engine

    engine = create_async_engine(live_env.db_url.replace('postgresql://', 'postgresql+psycopg://', 1))
    try:
        async with _app_of(live_env) as app:
            for commit in (True, False):
                label = f'sqlalchemy-{"commit" if commit else "rollback"}'
                data = _effect(live_env, label)
                async with engine.connect() as conn:
                    # SAFETY: the SQLAlchemy async connection is accepted by the runtime transaction adapter
                    tx = app.transaction(cast('perennial.AsyncDbConnection', conn))
                    sent = await tx.now.send(tx_effect, data)
                    held = await tx.after_commit.send_keyed(tx_effect, _effect(live_env, f'{label}-held'), key=_key(label))
                    if commit:
                        await conn.commit()
                    else:
                        await conn.rollback()
                assert isinstance(sent, perennial.SentOnCommit), sent
                assert isinstance(held, perennial.SendHeld), held
                if commit:
                    await _completed(app, sent.run, label)
                    answer = await _answer_of(app, held.call, live_env)
                    assert isinstance(answer, perennial.Sent), answer
                    await _completed(app, answer.run, f'{label}-held')
                    assert len(_markers(live_env, label)) == 1
                else:
                    assert not await _run_exists(app, sent.run)
                    assert not await _run_exists(app, held.run)
                    assert _markers(live_env, label) == []
    finally:
        await engine.dispose()


@pytest.mark.e2e
def test_blocking_psycopg_caller_transaction_commit_and_rollback(live_env: LiveEnv) -> None:
    """The blocking app: a send, a start and a start batch (written) and a keyed send (held) over a sync psycopg
    connection."""
    os.environ['PERENNIAL_APP_DATABASE_URL'] = live_env.app_db_url
    created = perennial.Perennial.create(
        DEFINITIONS,
        database=perennial.Database(url=live_env.db_url),
        app_databases=app_databases_of_env(),
    )
    assert isinstance(created, perennial.Ok), created
    with created.value as app:
        for commit in (True, False):
            label = f'blocking-{"commit" if commit else "rollback"}'
            data = _effect(live_env, label)
            with psycopg.connect(live_env.db_url) as conn:
                with conn.transaction():
                    # SAFETY: psycopg's blocking connection has the execute method of the DbConnection protocol.
                    tx = app.transaction(cast('perennial.DbConnection', conn))
                    sent = tx.now.send(tx_effect, data)
                    held = tx.after_commit.send_keyed(tx_effect, _effect(live_env, f'{label}-held'), key=_key(label))
                    started = tx.now.start(tx_flow, _effect(live_env, f'{label}-flow'))
                    batch = tx.now.start_batch(tx_flow, [perennial.StartItem(_effect(live_env, f'{label}-item'))])
                    if not commit:
                        raise psycopg.Rollback()  # the transaction block rolls back and ends without an error
            assert isinstance(sent, perennial.SentOnCommit), sent
            assert isinstance(held, perennial.SendHeld), held
            assert isinstance(started, perennial.StartedOnCommit), started
            assert isinstance(batch, perennial.BatchStartedOnCommit), batch
            if commit:
                assert _run_ends(app, sent.run, label)
                answer = _poll_blocking(app, held.call)
                assert isinstance(answer, perennial.Sent), answer
                assert _run_ends(app, answer.run, f'{label}-held')
                assert _run_ends(app, started.run, f'{label}-flow')
                assert [_run_ends(app, run, f'{label}-item') for run in batch.runs] == [True]
                for suffix in ('', '-held', '-flow', '-item'):
                    assert len(_markers(live_env, f'{label}{suffix}')) == 1
            else:
                assert not _run_exists_blocking(app, sent.run)
                assert not _run_exists_blocking(app, held.run)
                assert not any(_run_exists_blocking(app, run) for run in (started.run, *batch.runs))
                for suffix in ('', '-held', '-flow', '-item'):
                    assert _markers(live_env, f'{label}{suffix}') == []


def _run_ends(app: perennial.Perennial, run: perennial.AnyRunRef, expected: object) -> bool:  # SAFETY: `expected` is a value of any type (an outcome, a read or a record of the scenario); the function checks its type before it reads it
    ended = app.wait(run, max_wait=_RUN_WAIT)
    assert isinstance(ended, perennial.Completed), ended
    # SAFETY: the check above proves the outcome is Completed; its value has the run output type.
    return cast('perennial.Completed[object]', ended).value == expected


def _poll_blocking(app: perennial.Perennial, call: perennial.HeldCall) -> _HeldAnswer:
    deadline = time.monotonic() + _ANSWER_WAIT.total_seconds()

    def read() -> _HeldAnswer:
        # SAFETY: `call` is a held call of a held verb; `AnyHeldCall` is its stored and decoded form.
        result = app.held_answer(cast('perennial.AnyHeldCall', call))
        # SAFETY: the held-call answer is one of the shapes in `_HeldAnswer`; each caller narrows it by `isinstance`.
        return cast('_HeldAnswer', result)

    answer = read()
    while isinstance(answer, _PENDING):
        assert time.monotonic() < deadline, f'held_answer of {call!r} still {answer!r}'
        time.sleep(0.2)
        answer = read()
    return answer


# --- The text of a held call, and the repair of a lost reply


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('form', FORMS, ids=lambda form: form.name)
async def test_a_stored_held_call_text_gives_the_same_answer_in_another_app(live_env: LiveEnv, form: Form) -> None:
    """The caller stores `call.to_text()` and loses the reply: another app parses the text and reads the same answer, with
    run refs that carry the task name or the workflow name, version and form that the core recorded in the call."""
    async with _app_of(live_env) as app, _app_of(live_env) as other:
        task_label = f'text-{form.name}-task'
        flow_label = f'text-{form.name}-flow'
        graph_label = f'text-{form.name}-graph'
        task_held = await _in_psycopg_transaction(
            app, live_env, form, True, lambda tx: tx.after_commit.send_keyed(tx_effect, _effect(live_env, task_label), key=_key(task_label))
        )
        flow_held = await _in_psycopg_transaction(
            app, live_env, form, True, lambda tx: tx.after_commit.start_keyed(tx_flow, _effect(live_env, flow_label), key=_key(flow_label))
        )
        graph_held = await _in_psycopg_transaction(
            app, live_env, form, True, lambda tx: tx.after_commit.start_keyed(tx_graph, _effect(live_env, graph_label), key=_key(graph_label))
        )
        assert isinstance(task_held, perennial.SendHeld) and isinstance(flow_held, perennial.StartHeld)
        assert isinstance(graph_held, perennial.StartHeld)

        parsed_task = perennial.HeldCall.parse(task_held.call.to_text())
        assert isinstance(parsed_task, perennial.Ok) and isinstance(parsed_task.value, perennial.HeldKeyedSend)
        task_answer = await _answer_of(other, parsed_task.value, live_env)
        assert isinstance(task_answer, perennial.Sent), task_answer
        assert task_answer.run.id == task_held.run.id
        assert task_answer.run.task_name == tx_effect.name

        parsed_flow = perennial.HeldCall.parse(flow_held.call.to_text())
        assert isinstance(parsed_flow, perennial.Ok) and isinstance(parsed_flow.value, perennial.HeldKeyedStart)
        flow_answer = await _answer_of(other, parsed_flow.value, live_env)
        assert isinstance(flow_answer, perennial.Started), flow_answer
        assert isinstance(flow_answer.run, perennial.DurableRunRef)
        assert (flow_answer.run.workflow_name, flow_answer.run.workflow_version) == (tx_flow.name, tx_flow.version)

        parsed_graph = perennial.HeldCall.parse(graph_held.call.to_text())
        assert isinstance(parsed_graph, perennial.Ok) and isinstance(parsed_graph.value, perennial.HeldKeyedStart)
        graph_answer = await _answer_of(other, parsed_graph.value, live_env)
        assert isinstance(graph_answer, perennial.Started), graph_answer
        assert isinstance(graph_answer.run, perennial.GraphRunRef)
        assert (graph_answer.run.workflow_name, graph_answer.run.workflow_version) == (tx_graph.name, tx_graph.version)

        for label in (task_label, flow_label, graph_label):
            deadline = time.monotonic() + _RUN_WAIT.total_seconds()
            while len(_markers(live_env, label)) < 1 and time.monotonic() < deadline:
                await asyncio.sleep(0.2)
            assert len(_markers(live_env, label)) == 1


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_text_of_no_held_call_is_refused(live_env: LiveEnv) -> None:
    """`HeldCall.parse` of a text that is no held call gives the `InvalidCall` of the text form, not a defect."""
    parsed = perennial.HeldCall.parse('not-a-held-call')
    assert isinstance(parsed, perennial.Err), parsed
    assert isinstance(parsed.error, perennial.InvalidCall)


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('commit', [True, False], ids=['commit', 'rollback'])
async def test_start_and_signal_in_a_database_step(live_env: LiveEnv, commit: bool) -> None:
    """`tx.now.start` is written in the transaction of a database step, and `tx.after_commit.signal` is held there: a step
    that commits starts its child and signals the waiting run once; a step that fails rolls both back."""
    async with _app_of(live_env) as app:
        label = f'dbstep-{"commit" if commit else "rollback"}'
        waiting = await _start_waiting_flow(app, live_env, f'{label}-wait')
        data = DbStepIn(
            child=_effect(live_env, f'{label}-child'),
            target=waiting.id.to_text(),
            signal_label=f'{label}-wait',
            commit=commit,
        )
        started = await app.start(tx_db_flow, data)
        assert isinstance(started, perennial.Started), started
        ended = await app.wait(started.run, max_wait=_RUN_WAIT)
        if commit:
            assert isinstance(ended, perennial.Completed), ended
            child = perennial.WorkflowRunId.parse(ended.value)
            assert isinstance(child, perennial.Ok), child
            await _completed(app, tx_flow.ref(child.value), f'{label}-child')
            await _completed(app, waiting, f'from-step-{label}-wait')
            await _eventually(
                lambda: _async_value(len(_markers(live_env, f'{label}-child'))), lambda n: n == 1, 'the child of the step'
            )
        else:
            assert isinstance(ended, TxFailure), ended
            assert _markers(live_env, f'{label}-child') == []
            state = await app.state(waiting)
            assert isinstance(state, perennial.Found) and not isinstance(state.value.state, perennial.RunEnded), state
