# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Caller-transaction scenarios of the catalog (TXN-...), on live workers."""

from __future__ import annotations

import asyncio
import contextlib
import json
import time
from collections.abc import AsyncGenerator, Callable
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Final, cast
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import psycopg
import pytest
from psycopg import sql
from psycopg.rows import TupleRow

import perennial
from tests.conftest import create_temp_database, drop_temp_database
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import (
    IDLE_IN_TRANSACTION_SESSION_TIMEOUT,
    exit_code_of_start,
    live_worker_id,
    open_app,
    wait_for_workers,
    wait_until,
    when_range_open,
)
from tests.e2e.scenarios.helpers_a import check_fresh_app_reads
from tests.e2e.scenarios.helpers_h import wait_suspended_in
from tests.e2e.scenarios.programs import intake, storefront
from tests.e2e.scenarios.programs.intake import OrderRef, Paid
from tests.e2e.scenarios.topology import application_url
from tests.integration.test_pt_web_shell import asgi_get
from tests.json_support import json_list, json_object

STEP_BOUND: Final = timedelta(seconds=60)
"""How long a held call, a run or an answer may take to show its state on a loaded machine."""

@dataclass(frozen=True)
class Placed:
    """The answers of the calls that one order transaction made."""

    order_id: str
    sent: Any
    started: Any
    signalled: Any
    invoiced: Any
    keyed: Any


async def place_order(
    app: perennial.AsyncPerennial, prog: intake.Program, url: str, order_id: str, *, commit: bool
) -> Placed:
    """One application transaction: the order row, a send, a held keyed start, a held signal to that start, a start of a
    graph that the transaction writes, a keyed send; then the commit or the rollback of the application."""
    async with await psycopg.AsyncConnection.connect(application_url(url)) as connection:
        async with app.transaction(connection) as tx:
            await connection.execute('INSERT INTO e2e_orders (order_id) VALUES (%s)', (order_id,))
            ref = OrderRef(order_id=order_id)
            sent = await tx.now.send(prog.confirm_email, ref)
            started = await tx.after_commit.start_keyed(
                prog.fulfil, ref, key=perennial.Once(f'fulfil-{order_id}', keep=timedelta(hours=1))
            )
            assert isinstance(started, perennial.StartHeld), started
            signalled = await tx.after_commit.signal(started.run, Paid(amount_cents=1_000), match_key=order_id)
            invoiced = await tx.now.start(prog.invoice, ref)
            keyed = await tx.after_commit.send_keyed(
                prog.send_receipt, ref, key=perennial.Once(f'receipt-{order_id}', keep=timedelta(hours=1))
            )
        if commit:
            await connection.commit()
        else:
            await connection.rollback()
    assert isinstance(sent, perennial.SentOnCommit), sent
    assert isinstance(started, perennial.StartHeld), started
    assert isinstance(signalled, perennial.SignalHeld), signalled
    assert isinstance(invoiced, perennial.StartedOnCommit), invoiced
    assert isinstance(keyed, perennial.SendHeld), keyed
    return Placed(order_id=order_id, sent=sent, started=started, signalled=signalled, invoiced=invoiced, keyed=keyed)


async def answer_of[A](app: perennial.AsyncPerennial, call: perennial.HeldCall, *, wanted: type[A], what: str) -> A:
    """The answer of a held call once it is of type `wanted` (before that: not committed yet, not applied yet)."""

    async def read() -> A | None:
        # SAFETY: the callers pass the held call of a held verb; `AnyHeldCall` is its stored and decoded form
        answer: object = await app.held_answer(cast('perennial.AnyHeldCall', call))
        if not isinstance(answer, wanted):  # pyright: ignore[reportUnnecessaryIsInstance]  # SAFETY: held_answer returns the held answer or a not-applied outcome; `wanted` names which held answer the caller waits for
            return None
        # SAFETY: isinstance narrows the answer to the type that `wanted` names
        return cast('A', answer)

    return await wait_until(read, bound=STEP_BOUND, what=what)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_txn_01_order_intake_in_the_applications_own_transaction(scenario: Scenario) -> None:
    prog = intake.program()
    scenario.workers.start('tests.e2e.scenarios.programs.intake:app_shared_async', name='w1')
    with psycopg.connect(scenario.url, autocommit=True) as setup:
        setup.execute('CREATE TABLE e2e_orders (order_id text PRIMARY KEY)')
    async with open_app(prog.definitions, scenario.url) as app:
        await wait_for_workers(app, 1)
        # An id range is open once a worker booted; a call in a transaction must not meet ID_RANGE_NOT_OPEN.
        probe = await when_range_open(lambda: app.start(prog.invoice, OrderRef(order_id='probe')))
        # guarantee: R07p
        assert isinstance(probe, perennial.Started), probe
        url = scenario.url
        committed = await place_order(app, prog, url, 'o1', commit=True)
        rolled_back = await place_order(app, prog, url, 'o2', commit=False)

        # The commit: the send and the start with no key are visible at commit; every held call is applied after it, in order.
        # guarantee: O15p
        assert isinstance(committed.sent, perennial.SentOnCommit), committed.sent
        # guarantee: O16p
        assert isinstance(committed.started, perennial.StartHeld), committed.started
        # guarantee: O22p
        assert isinstance(committed.signalled, perennial.SignalHeld), committed.signalled
        # guarantee: P8-3
        assert isinstance(committed.invoiced, perennial.StartedOnCommit), committed.invoiced
        # guarantee: S21
        assert isinstance(committed.keyed, perennial.SendHeld), committed.keyed
        started = await answer_of(app, committed.started.call, wanted=perennial.Started, what='o1: the held start applied')
        assert started.run == committed.started.run, started
        signalled = await answer_of(app, committed.signalled.call, wanted=perennial.Signaled, what='o1: the held signal applied')
        assert isinstance(signalled, perennial.Signaled), signalled
        invoiced = committed.invoiced
        keyed = await answer_of(app, committed.keyed.call, wanted=perennial.Sent, what='o1: the keyed send applied')
        assert keyed.run == committed.keyed.run, keyed

        # Outcomes of the four runs, and the probe run that opened the id range.
        probe_end = await app.wait(probe.run, max_wait=STEP_BOUND)
        assert probe_end == perennial.Completed(intake.Done(effect='invoice', order_id='probe')), probe_end
        await inv.check_workflow_end(app, probe.run, perennial.RunEndKind.COMPLETED, probe_end)
        fulfil = committed.started.run
        end = await app.wait(fulfil, max_wait=STEP_BOUND)
        assert end == perennial.Completed(intake.Done(effect='fulfil', order_id='o1')), end
        await inv.check_workflow_end(app, fulfil, perennial.RunEndKind.COMPLETED, end)
        invoice_end = await app.wait(invoiced.run, max_wait=STEP_BOUND)
        assert invoice_end == perennial.Completed(intake.Done(effect='invoice', order_id='o1')), invoice_end
        await inv.check_workflow_end(app, invoiced.run, perennial.RunEndKind.COMPLETED, invoice_end)
        confirm_end = await app.wait(committed.sent.run, max_wait=STEP_BOUND)
        assert confirm_end == perennial.Completed(intake.Done(effect='confirm', order_id='o1')), confirm_end
        receipt_end = await app.wait(keyed.run, max_wait=STEP_BOUND)
        assert receipt_end == perennial.Completed(intake.Done(effect='receipt', order_id='o1')), receipt_end
        for task_run, subject in ((committed.sent.run, 'confirm_email'), (keyed.run, 'send_receipt')):
            state = await app.state(task_run)
            assert isinstance(state, perennial.Found), f'{subject}: {state}'
            assert state.value.state == perennial.RunEnded(end=perennial.RunEndKind.COMPLETED), f'{subject}: {state}'
        await check_fresh_app_reads(
            prog.definitions,
            url,
            [
                (probe.run, probe_end),
                (committed.sent.run, confirm_end),
                (fulfil, end),
                (invoiced.run, invoice_end),
                (keyed.run, receipt_end),
            ],
        )

        # The signal was applied after the start, and taken once.
        events = await inv.history(app, fulfil)
        started_at = [i for i, (_, e) in enumerate(events) if isinstance(e, perennial.WorkflowRunStartedEvent)]
        accepted_at = [i for i, (_, e) in enumerate(events) if isinstance(e, perennial.SignalAcceptedEvent)]
        assert len(started_at) == 1 and len(accepted_at) == 1 and started_at[0] < accepted_at[0], (started_at, accepted_at)
        assert len(inv.events_of(events, perennial.SignalConsumedEvent)) == 1
        assert inv.events_of(events, perennial.SignalNotConsumedAtEndEvent) == []
        await inv.check_signals_once(app, fulfil, [(perennial.SignalDelivery.BUFFERED, inv.SignalResolution.CONSUMED)])

        # The rollback: the held call text carries the aborted caller transaction, so each held call reads
        # CallNotCommitted at once, while the id window of today is still open. The calls of the committed twin were
        # applied above; no run, no effect, no row of the rollback exists.
        assert isinstance(rolled_back.sent, perennial.SentOnCommit), rolled_back.sent
        assert isinstance(rolled_back.started, perennial.StartHeld), rolled_back.started
        assert isinstance(rolled_back.signalled, perennial.SignalHeld), rolled_back.signalled
        assert isinstance(rolled_back.invoiced, perennial.StartedOnCommit), rolled_back.invoiced
        assert isinstance(rolled_back.keyed, perennial.SendHeld), rolled_back.keyed
        for call in (rolled_back.started.call, rolled_back.signalled.call, rolled_back.keyed.call):
            answer = await app.held_answer(call)
            assert isinstance(answer, perennial.CallNotCommitted), f'o2: a held call of the rolled back transaction: {answer}'
        for run in (rolled_back.sent.run, rolled_back.started.run, rolled_back.invoiced.run, rolled_back.keyed.run):
            state = await app.state(run)
            assert not isinstance(state, perennial.Found), f'o2: a run exists after the rollback: {state}'
        with psycopg.connect(url, autocommit=True) as check:
            rows = check.execute('SELECT order_id FROM e2e_orders ORDER BY order_id').fetchall()
        assert rows == [('o1',)], f'order rows: {rows}'
        assert len(rows) == 1, f'order_row count: {rows}'

        inv.check_effects_once(
            url, {'confirm': {'o1'}, 'fulfil': {'o1'}, 'invoice': {'o1', 'probe'}, 'receipt': {'o1'}}
        )
        inv.check_body_starts(
            url, {('confirm', 'o1'): 1, ('fulfil', 'o1'): 1, ('invoice', 'o1'): 1, ('invoice', 'probe'): 1, ('receipt', 'o1'): 1}
        )
        await inv.check_no_stuck_run(app)


async def _keep_the_transaction_open(connection: psycopg.AsyncConnection[TupleRow]) -> None:
    """The application's own session setting: its transaction may stay idle while the test calls Perennial. (The
    scenario database ends a transaction that is idle for two seconds.)"""
    await connection.execute('SET idle_in_transaction_session_timeout = 0')


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_txn_01_a_written_run_is_readable_at_the_commit_and_a_held_start_waits_while_no_worker_runs(
    scenario: Scenario,
) -> None:
    """No worker process exists when the application commits, so only the application's own transaction can have made
    the sent run and the run of the start with no key: both are readable right after the commit, and nothing of the
    workflow ran. The keyed start of the same transaction is held and not applied. Before the commit no run exists. The
    next worker applies the held start and runs all three."""
    prog = intake.program()
    locator = 'tests.e2e.scenarios.programs.intake:app_shared_async'
    first = scenario.workers.start(locator, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, first.pid)
        # The first worker opens the id range of today; a send in a caller transaction needs an open range.
        probe = await when_range_open(lambda: app.start(prog.invoice, OrderRef(order_id='probe')))
        assert isinstance(probe, perennial.Started), probe
        probe_end = await app.wait(probe.run, max_wait=STEP_BOUND)
        assert probe_end == perennial.Completed(intake.Done(effect='invoice', order_id='probe')), probe_end

        # The process of the only worker ended, and none of its children is left: nothing can apply a held call.
        assert first.terminate() == 0, first.log_tail()
        assert not first.alive() and first.leaked_children() == []

        order = OrderRef(order_id='o1')
        async with await psycopg.AsyncConnection.connect(application_url(scenario.url)) as connection:
            await _keep_the_transaction_open(connection)
            async with app.transaction(connection) as tx:
                sent = await tx.now.send(prog.confirm_email, order)
                written = await tx.now.start(prog.invoice, order)
                held = await tx.after_commit.start_keyed(
                    prog.invoice, OrderRef(order_id='o2'), key=perennial.Once('invoice-o2', keep=timedelta(hours=1))
                )
            assert isinstance(sent, perennial.SentOnCommit), sent
            assert isinstance(written, perennial.StartedOnCommit), written
            assert isinstance(held, perennial.StartHeld), held
            for run in (sent.run, written.run, held.run):
                unseen = await app.state(run)
                assert isinstance(unseen, perennial.NotRead), f'a run is readable before the commit: {unseen}'
                assert isinstance(unseen.reason, perennial.RunNotFoundMayStillCommit), unseen
            await connection.commit()
        visible = await app.state(sent.run)
        pending = await app.held_answer(held.call)
        # guarantee: O22p
        assert isinstance(visible, perennial.Found), f'the sent run is not readable at the commit: {visible}'
        assert visible.value.state == perennial.TaskRunOpen(code=perennial.TaskRunStateCode.WAITING), visible
        assert visible.value.origin == perennial.SentByCaller(), visible
        written_state = await app.state(written.run)
        assert isinstance(written_state, perennial.Found), f'the run of the start is not readable at the commit: {written_state}'
        assert written_state.value.state == perennial.WorkflowRunOpen(code=perennial.WorkflowRunStateCode.ACTIVE), written_state
        # guarantee: O22p
        assert isinstance(pending, perennial.CallNotYetApplied), f'the held start before any worker ran: {pending}'
        not_started = await app.state(held.run)
        assert isinstance(not_started, perennial.NotRead), not_started

        second = scenario.workers.start(locator, name='w2')
        await live_worker_id(app, second.pid)
        started = await answer_of(app, held.call, wanted=perennial.Started, what='o2: the held start applied')
        assert started.run == held.run, started
        sent_end = await app.wait(sent.run, max_wait=STEP_BOUND)
        assert sent_end == perennial.Completed(intake.Done(effect='confirm', order_id='o1')), sent_end
        start_end = await app.wait(started.run, max_wait=STEP_BOUND)
        assert start_end == perennial.Completed(intake.Done(effect='invoice', order_id='o2')), start_end
        written_end = await app.wait(written.run, max_wait=STEP_BOUND)
        assert written_end == perennial.Completed(intake.Done(effect='invoice', order_id='o1')), written_end
        await check_fresh_app_reads(
            prog.definitions, scenario.url, [(sent.run, sent_end), (written.run, written_end), (started.run, start_end)]
        )
        inv.check_effects_once(scenario.url, {'confirm': {'o1'}, 'invoice': {'probe', 'o1', 'o2'}})
        inv.check_body_starts(
            scenario.url,
            {('confirm', 'o1'): 1, ('invoice', 'probe'): 1, ('invoice', 'o1'): 1, ('invoice', 'o2'): 1},
        )
        await inv.check_no_stuck_run(app)


def _advisory_locks_not_shared(url: str, backend_pid: int) -> list[tuple[int, int, str]]:
    """The advisory locks that the backend `backend_pid` holds or waits for in a mode that stops another holder:
    `(namespace, key, mode)`. Perennial serializes the writers of one run, one key of a run limit and one root start id
    with such locks."""
    with psycopg.connect(url, autocommit=True) as connection:
        rows = connection.execute(
            "SELECT classid::bigint, objid::bigint, mode FROM pg_locks "
            "WHERE pid = %s AND locktype = 'advisory' AND mode <> 'ShareLock' ORDER BY 1, 2",
            (backend_pid,),
        ).fetchall()
    return [(int(row[0]), int(row[1]), str(row[2])) for row in rows]


def _lockable_workflow_runs(url: str) -> int:
    """How many workflow runs of the database no open transaction has locked: `SKIP LOCKED` passes over the others."""
    with psycopg.connect(url, autocommit=True) as connection:
        rows = connection.execute('SELECT 1 FROM perennial.perennial_workflow_runs FOR UPDATE SKIP LOCKED').fetchall()
    return len(rows)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_txn_01_an_open_application_transaction_stops_no_command_on_the_runs_and_the_key_that_it_names(
    scenario: Scenario,
) -> None:
    """The application's transaction signals two waiting runs, sends under a key and starts a graph, and stays open.
    The transaction writes the send and the start, and holds the other calls: it has no lock that stops another writer, and a signal, a cancel and a send with
    the same key from another connection answer while it is open. After the commit each held call answers what the
    concurrent commands left."""
    prog = intake.program()
    worker = scenario.workers.start('tests.e2e.scenarios.programs.intake:app_shared_async', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        waiting: dict[str, perennial.DurableRunRef[OrderRef, intake.Done, Any]] = {}
        for order_id in ('to-signal', 'to-cancel'):
            order = OrderRef(order_id=order_id)
            started = await when_range_open(lambda order=order: app.start(prog.fulfil, order))
            assert isinstance(started, perennial.Started), started
            waiting[order_id] = started.run
        for order_id, run in waiting.items():
            await wait_suspended_in(app, run, perennial.StepKind.WAIT_FOR_FIRST, what=f'{order_id} waits for its Paid signal')

        order = OrderRef(order_id='o1')
        key = perennial.Once('receipt-o1', keep=timedelta(hours=1))
        async with await psycopg.AsyncConnection.connect(application_url(scenario.url)) as connection:
            await _keep_the_transaction_open(connection)
            signals: dict[str, perennial.HeldCall] = {}
            async with app.transaction(connection) as tx:
                sent = await tx.now.send(prog.confirm_email, order)
                for order_id, run in waiting.items():
                    signal = await tx.after_commit.signal(run, Paid(amount_cents=1), match_key=order_id)
                    assert isinstance(signal, perennial.SignalHeld), signal
                    signals[order_id] = signal.call
                keyed = await tx.after_commit.send_keyed(prog.send_receipt, order, key=key)
                graph = await tx.now.start(prog.invoice, order)
            assert isinstance(sent, perennial.SentOnCommit), sent
            assert isinstance(keyed, perennial.SendHeld) and isinstance(graph, perennial.StartedOnCommit), (keyed, graph)

            # The locks of the open transaction, read from another connection.
            assert connection.info.transaction_status is psycopg.pq.TransactionStatus.INTRANS
            held_alone = _advisory_locks_not_shared(scenario.url, connection.info.backend_pid)
            # guarantee: P8-3
            assert held_alone == [], f'the open transaction holds locks that stop other writers: {held_alone}'
            # The two waiting runs are the only workflow runs of the database.
            lockable = _lockable_workflow_runs(scenario.url)
            # guarantee: P8-3
            assert lockable == len(waiting), f'the open transaction locked a row of a waiting run: {lockable} are free'

            # Another caller's commands on the same runs and the same key, before the commit.
            signalled = await app.signal(waiting['to-signal'], Paid(amount_cents=1), match_key='to-signal')
            # guarantee: P8-3
            assert isinstance(signalled, perennial.Signaled), f'a signal beside the open transaction: {signalled}'
            cancelled = await app.cancel(
                waiting['to-cancel'], running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='beside a transaction'
            )
            assert isinstance(cancelled, perennial.Applied), f'a cancel beside the open transaction: {cancelled}'
            other = await app.send_keyed(prog.send_receipt, order, key=key)
            # guarantee: P8-3
            assert isinstance(other, perennial.Sent), f'a send with the key of the open transaction: {other}'
            fulfilled = await app.wait(waiting['to-signal'], max_wait=STEP_BOUND)
            assert fulfilled == perennial.Completed(intake.Done(effect='fulfil', order_id='to-signal')), fulfilled
            stopped = await app.wait(waiting['to-cancel'], max_wait=STEP_BOUND)
            assert isinstance(stopped, perennial.NotCompleted) and isinstance(stopped.reason, perennial.Cancelled), stopped
            assert connection.info.transaction_status is psycopg.pq.TransactionStatus.INTRANS
            assert isinstance(await app.held_answer(keyed.call), perennial.CallNotCommittedYet)
            await connection.commit()

        # After the commit: both signals meet an ended run, the keyed send names the run of the other caller.
        for order_id, call in signals.items():
            refused = await answer_of(app, call, wanted=perennial.NotSignaled, what=f'{order_id}: the held signal answered')
            assert isinstance(refused.reason, perennial.RunAlreadyEnded), (order_id, refused)
        replayed = await answer_of(app, keyed.call, wanted=perennial.AlreadySent, what='the held keyed send answered')
        assert replayed.run.id == other.run.id, (replayed, other)
        for run, effect in ((sent.run, 'confirm'), (other.run, 'receipt'), (graph.run, 'invoice')):
            end = await app.wait(run, max_wait=STEP_BOUND)
            assert end == perennial.Completed(intake.Done(effect=effect, order_id='o1')), (effect, end)
        inv.check_effects_once(
            scenario.url, {'fulfil': {'to-signal'}, 'confirm': {'o1'}, 'receipt': {'o1'}, 'invoice': {'o1'}}
        )
        await inv.check_no_stuck_run(app)


HOLD_OUTBOX_DELETE: Final = """
CREATE OR REPLACE FUNCTION e2e_hold_outbox_delete() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_sleep(600);
    RETURN OLD;
END $$;
CREATE TRIGGER e2e_hold_outbox_delete BEFORE DELETE ON public.perennial_app_outbox
FOR EACH ROW EXECUTE FUNCTION e2e_hold_outbox_delete();
"""
"""Holds the delete of every outbox row after the relay committed its apply on the Perennial database, for longer than all waits of phase 1."""


@dataclass(frozen=True)
class CartCalls:
    """The held calls of one cart transaction on the app database outbox."""

    cart_id: str
    started: Any
    sent: Any
    session: Any


def _producer_with_app_database(
    prog: storefront.Program, perennial_url: str, app_url: str,
    relay_wake: perennial.RelayWake = perennial.RelayWake.poll(storefront.POLL_EVERY),
) -> perennial.AsyncPerennial:
    created = perennial.AsyncPerennial.create(
        prog.definitions,
        database=perennial.Database(url=perennial_url),
        app_databases=(perennial.AppDatabase(storefront.SALES_DATABASE, url=app_url, relay_wake=relay_wake),),
    )
    assert isinstance(created, perennial.Ok), created
    return created.value


def _hold_outbox_deletes(app_url: str) -> None:
    with psycopg.connect(app_url, autocommit=True) as setup:
        setup.execute(HOLD_OUTBOX_DELETE)  # type: ignore[arg-type]  # SAFETY: psycopg types the query as a literal string; the query here is a constant of this test


def _release_outbox_deletes(app_url: str) -> None:
    with psycopg.connect(app_url, autocommit=True) as setup:
        setup.execute(
            'SELECT pg_terminate_backend(pid) FROM pg_stat_activity '
            'WHERE datname = current_database() AND pid <> pg_backend_pid()'
        )
        setup.execute('DROP TRIGGER IF EXISTS e2e_hold_outbox_delete ON public.perennial_app_outbox')
        setup.execute('DROP FUNCTION IF EXISTS e2e_hold_outbox_delete()')


def _outbox_count(app_url: str) -> int:
    with psycopg.connect(app_url, autocommit=True) as conn:
        row = conn.execute('SELECT count(*) FROM public.perennial_app_outbox').fetchone()
    assert row is not None
    return int(row[0])


def _cart_rows(app_url: str) -> int:
    with psycopg.connect(app_url, autocommit=True) as conn:
        row = conn.execute('SELECT count(*) FROM e2e_carts').fetchone()
    assert row is not None
    return int(row[0])


async def _outbox_empty(app_url: str) -> bool | None:
    return True if _outbox_count(app_url) == 0 else None


async def _commit_cart(
    app: perennial.AsyncPerennial, prog: storefront.Program, app_url: str, cart_id: str
) -> CartCalls:
    """One application transaction on the app database: the cart row, a held start of checkout, a held email send
    and a held signal_or_start of cart_session; then the commit of the application."""
    async with await psycopg.AsyncConnection.connect(app_url) as connection:
        async with connection.transaction():
            tx = app.transaction(connection, database=storefront.SALES_DATABASE)
            await connection.execute('INSERT INTO e2e_carts (cart_id) VALUES (%s)', (cart_id,))
            ref = storefront.CartRef(cart_id=cart_id)
            started = await tx.after_commit.start(prog.checkout, ref)
            sent = await tx.after_commit.send(prog.email, ref)
            session = await tx.after_commit.signal_or_start(
                prog.cart_session,
                ref,
                storefront.GoSignal(note=f'note-{cart_id}'),
                key=perennial.Once(f'cart-session-{cart_id}', keep=timedelta(hours=1)),
                match_key=cart_id,
            )
    assert isinstance(started, perennial.StartHeld), started
    assert isinstance(sent, perennial.SendHeld), sent
    assert isinstance(session, perennial.SignalOrStartHeld), session
    return CartCalls(cart_id=cart_id, started=started, sent=sent, session=session)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_txn_02_storefront_on_its_own_database(scenario: Scenario) -> None:
    """The outbox of a separate app database: a poll relay delivers durable starts, a LISTEN relay delivers task sends
    and signals, and a worker killed after an apply and before its delete loses no effect and causes no second run."""
    prog = storefront.program()
    app_admin_url, app_db_name, app_db_url = create_temp_database(
        idle_in_transaction_timeout=IDLE_IN_TRANSACTION_SESSION_TIMEOUT
    )
    poll: Any = None
    listen: Any = None
    try:
        with psycopg.connect(app_db_url, autocommit=True) as setup:
            setup.execute('CREATE TABLE e2e_carts (cart_id text PRIMARY KEY)')  # type: ignore[arg-type]  # SAFETY: psycopg types the query as a literal string; the query here is a constant of this test
        async with _producer_with_app_database(prog, scenario.url, app_db_url) as app:
            # A short worker with no app database installs the Perennial schema (and opens today's id range), so the
            # application can install the outbox table before its worker starts.
            setup = scenario.workers.start(
                'tests.e2e.scenarios.programs.storefront:app_poll', name='setup', env={storefront.APP_DATABASE_URL_VARIABLE: ''}
            )
            await live_worker_id(app, setup.pid)
            setup.terminate()
            installed = await app.ops.install_outbox(storefront.SALES_DATABASE)
            # guarantee: O17p
            assert isinstance(installed, perennial.OutboxInstalled), installed

            # Phase 1: the poll relay applies a durable checkout start, then blocks before its row delete.
            _hold_outbox_deletes(app_db_url)
            poll = scenario.workers.start(
                'tests.e2e.scenarios.programs.storefront:app_poll',
                name='poll',
                env={storefront.APP_DATABASE_URL_VARIABLE: app_db_url},
            )
            await live_worker_id(app, poll.pid)
            first = [await _commit_cart(app, prog, app_db_url, f'c{n:02d}') for n in range(10)]
            # The poll relay applied c00 and its checkout ran; the delete of the applied outbox row is held, so the
            # outbox row stays until the kill.

            async def c00_found() -> bool | None:
                state = await app.state(first[0].started.run)
                return True if isinstance(state, perennial.Found) else None

            await wait_until(c00_found, bound=STEP_BOUND, what='c00: the poll relay created its checkout run')
            first_end = await app.wait(first[0].started.run, max_wait=STEP_BOUND)
            # guarantee: O18p
            assert first_end == perennial.Completed(storefront.Done(effect='checkout', cart_id='c00')), first_end
            # The relay gives the held delete up at its work deadline and applies the email row next. The kill takes an
            # email that runs, and an email has no retry. So its end comes first.

            async def c00_email_found() -> bool | None:
                state = await app.state(first[0].sent.run)
                return True if isinstance(state, perennial.Found) else None

            await wait_until(c00_email_found, bound=STEP_BOUND, what='c00: the poll relay applied the email send')
            first_email = await app.wait(first[0].sent.run, max_wait=STEP_BOUND)
            assert first_email == perennial.Completed(storefront.Done(effect='email', cart_id='c00')), first_email
            # guarantee: O19p
            assert _outbox_count(app_db_url) == 30, 'the applied rows were not deleted: the trigger holds the delete'
            for held in first[1:]:
                pending = await app.held_answer(held.started.call)
                # guarantee: O21p
                assert isinstance(pending, perennial.CallNotYetApplied), pending

            # The kill lands after the apply commit and before the delete: the outbox rows stay.
            poll.kill_tree()
            # guarantee: O16p
            assert not poll.alive(), 'the poll worker is dead'
            assert _outbox_count(app_db_url) == 30, 'the killed worker deleted no outbox row'
            _release_outbox_deletes(app_db_url)

            # Phase 2: the fresh LISTEN relay cleans the applied row without a second run and delivers the rest.
            listen = scenario.workers.start(
                'tests.e2e.scenarios.programs.storefront:app_listen',
                name='listen',
                env={storefront.APP_DATABASE_URL_VARIABLE: app_db_url},
            )
            await live_worker_id(app, listen.pid)
            await wait_until(lambda: _outbox_empty(app_db_url), bound=STEP_BOUND, what='the first batch outbox empty')
            for held in first[1:]:
                answer = await answer_of(
                    app, held.started.call, wanted=perennial.Started, what=f'{held.cart_id}: the fresh relay applied it'
                )
                assert answer.run.id == held.started.run.id, answer

            second = [await _commit_cart(app, prog, app_db_url, f'c{n:02d}') for n in range(10, 20)]
            await wait_until(lambda: _outbox_empty(app_db_url), bound=STEP_BOUND, what='the second batch outbox empty')

            carts = first + second
            for cart in carts:
                started = await answer_of(
                    app, cart.started.call, wanted=perennial.Started, what=f'{cart.cart_id}: checkout start applied'
                )
                assert started.run.id == cart.started.run.id, started
                sent = await answer_of(
                    app, cart.sent.call, wanted=perennial.Sent, what=f'{cart.cart_id}: email send applied'
                )
                assert sent.run.id == cart.sent.run.id, sent
                session = await answer_of(
                    app, cart.session.call, wanted=perennial.StartedWithSignal,
                    what=f'{cart.cart_id}: cart session signal_or_start applied',
                )
                assert session.run.id == cart.session.run.id, session

                checkout_end = await app.wait(started.run, max_wait=STEP_BOUND)
                assert checkout_end == perennial.Completed(storefront.Done(effect='checkout', cart_id=cart.cart_id)), checkout_end
                await inv.check_workflow_end(app, started.run, perennial.RunEndKind.COMPLETED, checkout_end)
                session_end = await app.wait(session.run, max_wait=STEP_BOUND)
                assert session_end == perennial.Completed(f'note-{cart.cart_id}'), session_end
                await inv.check_workflow_end(app, session.run, perennial.RunEndKind.COMPLETED, session_end)
                await inv.check_signals_once(
                    app, session.run, [(session.sent.delivery, inv.SignalResolution.CONSUMED)]
                )
                email_end = await app.wait(sent.run, max_wait=STEP_BOUND)
                assert email_end == perennial.Completed(storefront.Done(effect='email', cart_id=cart.cart_id)), email_end

            assert _cart_rows(app_db_url) == 20, f'cart rows: {_cart_rows(app_db_url)}'
            ids = {f'c{n:02d}' for n in range(20)}
            inv.check_effects_once(scenario.url, {'checkout': ids, 'email': ids})
            inv.check_body_starts(
                scenario.url,
                {
                    **{('checkout_step', cart_id): 1 for cart_id in ids},
                    **{('email', cart_id): 1 for cart_id in ids},
                },
            )
            assert ledger.repeats(scenario.url) == [], ledger.repeats(scenario.url)
            await inv.check_no_stuck_run(app)
    finally:
        for worker in (poll, listen):
            if worker is not None and worker.alive():
                worker.terminate()
        with psycopg.connect(app_db_url, autocommit=True) as cleanup:
            cleanup.execute('DROP TRIGGER IF EXISTS e2e_hold_outbox_delete ON public.perennial_app_outbox')
            cleanup.execute('DROP FUNCTION IF EXISTS e2e_hold_outbox_delete()')
        drop_temp_database(app_admin_url, app_db_name)


# --- The relay wake of a worker

ANSWER_READ_PAUSE: Final = timedelta(milliseconds=20)
"""Engine tuning: the time between two reads of the answer of a held call. A longer pause makes the measured times
longer by as much; every time that the test compares holds for any pause."""
SAFETY_PASS_EVERY: Final = timedelta(seconds=5)
"""The wait of a listening relay after a pass when no notice comes (`RELAY_LISTEN_SAFETY_PASS_EVERY` of
core/worker/src/worker/relay/wake.rs)."""
PASS_MARGIN: Final = timedelta(seconds=1)
"""What one pass over one row and the reads around it may take on a loaded machine (the relay tests of the core use the
same margin). The longest measured time from the commit of a call until it was applied, with three test processes at once
on 16 cores at a load of 40: 0.038 s with a notice, 0.313 s with a poll every 0.2 s, 5.023 s with the safety pass alone.
It stays well below `SAFETY_PASS_EVERY`: a call that is committed right after a pass and applied within it did not wait for
the safety pass."""
ROUNDS: Final = 3
"""Engine tuning: the calls that the test measures for each relay wake. Each one alone decides."""
WORKER_SESSIONS: Final = 'e2e_relay_worker'
"""The application name of the sessions that the worker under test opens on the app database. Its relay holds one session
for its passes, and one more when it listens (core/worker/src/worker/connection_fit/app_database_relays.rs)."""


@contextlib.asynccontextmanager
async def _app_database_with_outbox(scenario: Scenario, prog: storefront.Program) -> AsyncGenerator[str]:
    """A fresh app database with the table of the application and the outbox table; gives its URL. A short worker with no
    app database installs the Perennial schema first: the install of the outbox compares the two installations."""
    admin_url, name, url = create_temp_database(idle_in_transaction_timeout=IDLE_IN_TRANSACTION_SESSION_TIMEOUT)
    try:
        with psycopg.connect(url, autocommit=True) as connection:
            connection.execute('CREATE TABLE e2e_carts (cart_id text PRIMARY KEY)')
        async with _producer_with_app_database(prog, scenario.url, url) as app:
            setup = scenario.workers.start(
                'tests.e2e.scenarios.programs.storefront:app_poll', name='setup',
                env={storefront.APP_DATABASE_URL_VARIABLE: ''},
            )
            await live_worker_id(app, setup.pid)
            setup.terminate()
            installed = await app.ops.install_outbox(storefront.SALES_DATABASE)
            assert isinstance(installed, perennial.OutboxInstalled), installed
        yield url
    finally:
        # The workers that relay this database stop first: a dropped database ends their relay with an error.
        for worker in scenario.workers.started:
            worker.terminate()
        drop_temp_database(admin_url, name)


def _url_of_the_worker(app_url: str) -> str:
    """The app database URL for the worker under test: its sessions have the application name `WORKER_SESSIONS`."""
    parts = urlsplit(app_url)
    return urlunsplit(parts._replace(query=urlencode([*parse_qsl(parts.query), ('application_name', WORKER_SESSIONS)])))


def _sessions_of_the_worker(app_url: str) -> int:
    """The open sessions of the worker under test on the app database."""
    with psycopg.connect(app_url, autocommit=True) as connection:
        row = connection.execute(
            'SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND application_name = %s',
            (WORKER_SESSIONS,),
        ).fetchone()
    assert row is not None
    return int(row[0])


@dataclass(frozen=True)
class ApplyTimes:
    """When a relay applied the held start of a cart, on the monotonic clock of the test."""

    committed_at: float
    not_applied_at: float
    """The begin of the last read that did not find it applied, or the time before the commit when there is none. The
    pass that applied it ended later, so a relay that hears nothing passes again `SAFETY_PASS_EVERY` later at the earliest."""
    applied_by: float
    """The end of the first read that found it applied."""


async def _apply_times(
    app: perennial.AsyncPerennial, prog: storefront.Program, app_url: str, cart_id: str
) -> ApplyTimes:
    """Commit one cart through `app` and read the answer of its held start until a relay applied it."""
    not_applied_at = time.monotonic()
    cart = await _commit_cart(app, prog, app_url, cart_id)
    committed_at = time.monotonic()
    while True:
        asked_at = time.monotonic()
        answer = await app.held_answer(cart.started.call)
        read_at = time.monotonic()
        if isinstance(answer, perennial.Started):
            return ApplyTimes(committed_at=committed_at, not_applied_at=not_applied_at, applied_by=read_at)
        assert isinstance(answer, perennial.CallNotYetApplied), f'{cart_id}: {answer}'
        assert read_at - committed_at < STEP_BOUND.total_seconds(), f'{cart_id}: not applied within {STEP_BOUND}'
        not_applied_at = asked_at
        await asyncio.sleep(ANSWER_READ_PAUSE.total_seconds())


async def _check_carts_done(app: perennial.AsyncPerennial, url: str, cart_ids: set[str]) -> None:
    """Every call of every cart had its effect once."""

    async def applied() -> bool | None:
        effects = {(effect.effect, effect.key) for effect in ledger.effects(url)}
        return True if {(e, c) for e in ('checkout', 'email') for c in cart_ids} <= effects else None

    async def ended() -> bool | None:
        for open_runs in (
            perennial.RunFilter.open_workflow_runs(states=frozenset({perennial.WorkflowRunStateCode.ACTIVE})), perennial.RunFilter.open_task_runs(states=frozenset({perennial.TaskRunStateCode.CLAIMED, perennial.TaskRunStateCode.RUNNING, perennial.TaskRunStateCode.CANCELLING})),
        ):
            listed = await app.ops.list_runs(open_runs, page_size=1)
            assert isinstance(listed, perennial.Found), listed
            if listed.value.items:
                return None
        return True

    await wait_until(applied, bound=STEP_BOUND, what=f'the effects of {sorted(cart_ids)}')
    # A body writes its effect before its run ends. A run that never ends fails here at the bound.
    await wait_until(ended, bound=STEP_BOUND, what=f'the ends of the runs of {sorted(cart_ids)}')
    inv.check_effects_once(url, {'checkout': cart_ids, 'email': cart_ids})
    await inv.check_no_stuck_run(app)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_txn_02_a_listening_relay_applies_a_call_at_its_notice_and_one_without_a_notice_at_the_safety_pass(
    scenario: Scenario,
) -> None:
    """The worker declares a relay that listens. A call whose commit sends the notice is applied at the notice; a call of
    an application that declares a polling relay sends no notice, and waits for the safety pass of the worker: the
    worker does not poll between the two."""
    prog = storefront.program()
    async with _app_database_with_outbox(scenario, prog) as app_db_url:
        worker = scenario.workers.start(
            'tests.e2e.scenarios.programs.storefront:app_listen', name='listen',
            env={storefront.APP_DATABASE_URL_VARIABLE: _url_of_the_worker(app_db_url)},
        )
        listening = perennial.RelayWake.listen_on_database_url()
        async with (
            _producer_with_app_database(prog, scenario.url, app_db_url, listening) as app,
            _producer_with_app_database(prog, scenario.url, app_db_url) as app_without_notices,
        ):
            await live_worker_id(app, worker.pid)
            last = await _apply_times(app, prog, app_db_url, 'first')
            # guarantee: O19p
            assert _sessions_of_the_worker(app_db_url) == 2, 'the relay of the worker holds no session for its LISTEN'
            # Each later call is committed right after a pass: the next safety pass is not due yet.
            for number in range(ROUNDS):
                heard = await _apply_times(app, prog, app_db_url, f'notice-{number}')
                waited = heard.applied_by - heard.committed_at
                since_pass = heard.applied_by - last.not_applied_at
                # guarantee: O21p
                assert waited < PASS_MARGIN.total_seconds() and since_pass < SAFETY_PASS_EVERY.total_seconds(), (
                    f'notice-{number}: applied {waited:.2f} s after its commit, {since_pass:.2f} s after the last pass: '
                    f'not at its notice'
                )
                last = heard

            silent = await _apply_times(app_without_notices, prog, app_db_url, 'silent')
            since_pass = silent.applied_by - last.not_applied_at
            waited = silent.applied_by - silent.committed_at
            # guarantee: O19p
            assert since_pass >= SAFETY_PASS_EVERY.total_seconds(), (
                f'applied {since_pass:.2f} s after the last pass with no notice: the relay reads the outbox more often '
                f'than its safety pass'
            )
            # guarantee: O21p
            assert waited < (SAFETY_PASS_EVERY + PASS_MARGIN).total_seconds(), (
                f'applied {waited:.2f} s after its commit, later than the safety pass'
            )
            await _check_carts_done(app, scenario.url, {'first', *(f'notice-{n}' for n in range(ROUNDS)), 'silent'})


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_txn_02_a_polling_relay_applies_a_call_within_its_interval_and_holds_no_listen(scenario: Scenario) -> None:
    prog = storefront.program()
    async with _app_database_with_outbox(scenario, prog) as app_db_url:
        worker = scenario.workers.start(
            'tests.e2e.scenarios.programs.storefront:app_poll', name='poll',
            env={storefront.APP_DATABASE_URL_VARIABLE: _url_of_the_worker(app_db_url)},
        )
        async with _producer_with_app_database(prog, scenario.url, app_db_url) as app:
            await live_worker_id(app, worker.pid)
            await _apply_times(app, prog, app_db_url, 'first')
            # guarantee: O19p
            assert _sessions_of_the_worker(app_db_url) == 1, 'a relay that polls holds a session for a LISTEN'
            for number in range(ROUNDS):
                polled = await _apply_times(app, prog, app_db_url, f'poll-{number}')
                waited = polled.applied_by - polled.committed_at
                # guarantee: O21p
                assert waited < (storefront.POLL_EVERY + PASS_MARGIN).total_seconds(), (
                    f'poll-{number}: applied {waited:.2f} s after its commit, with a poll every {storefront.POLL_EVERY}'
                )
            await _check_carts_done(app, scenario.url, {'first', *(f'poll-{n}' for n in range(ROUNDS))})


@dataclass(frozen=True)
class ListenRefusal:
    """A session URL on which the LISTEN of a relay cannot work, and how the worker refuses its start."""

    session_url_of: Callable[[str], str]
    """The session URL, from the URL of the Perennial database."""
    exit_code: int
    """The exit code of `perennial worker` for the refusal: 3 a deployment problem."""
    line: str


LISTEN_REFUSALS: Final = [
    # The Perennial database gets no notice of the app database.
    pytest.param(
        ListenRefusal(
            session_url_of=lambda perennial_url: perennial_url,
            exit_code=3,
            line='worker refused (APP_DATABASE_RELAY_LISTEN_NOT_DELIVERED)',
        ),
        id='listen_on_another_database',
    ),
]

NOTHING_ANSWERS_URL: Final = 'postgresql://postgres@127.0.0.1:1/no_server'


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('refusal', LISTEN_REFUSALS)
async def test_txn_02_a_worker_whose_relay_cannot_listen_refuses_its_start_and_relays_nothing(
    scenario: Scenario, refusal: ListenRefusal
) -> None:
    """A LISTEN that can never work is a wrong configuration: the worker exits at its start, names the cause, and the
    committed calls stay in the outbox. The same worker app with a session URL of the app database relays them."""
    prog = storefront.program()
    locator = 'tests.e2e.scenarios.programs.storefront:app_listen_on_session_url'
    async with _app_database_with_outbox(scenario, prog) as app_db_url:
        async with _producer_with_app_database(prog, scenario.url, app_db_url) as app:
            cart = await _commit_cart(app, prog, app_db_url, 'c1')
            deaf = scenario.workers.start(
                locator, name='deaf',
                env={
                    storefront.APP_DATABASE_URL_VARIABLE: app_db_url,
                    storefront.SESSION_URL_VARIABLE: refusal.session_url_of(scenario.url),
                },
            )
            started = await exit_code_of_start(deaf)
            # guarantee: O19p
            assert started == refusal.exit_code, f'the worker that cannot listen: {started}; {deaf.log_tail()}'
            lines = deaf.log_tail().splitlines()
            # guarantee: O19p
            assert any(line.startswith(refusal.line) for line in lines), lines
            assert deaf.leaked_children() == []
            for call in (cart.started.call, cart.sent.call, cart.session.call):
                assert isinstance(await app.held_answer(call), perennial.CallNotYetApplied)
            assert _outbox_count(app_db_url) == 3

            hearing = scenario.workers.start(
                locator, name='hearing',
                env={storefront.APP_DATABASE_URL_VARIABLE: app_db_url, storefront.SESSION_URL_VARIABLE: app_db_url},
            )
            await live_worker_id(app, hearing.pid)
            await _check_carts_done(app, scenario.url, {'c1'})


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_txn_02_a_worker_whose_app_database_does_not_answer_its_listen_serves_and_relays_by_polling(
    scenario: Scenario,
) -> None:
    """Nothing answers on the URL of the LISTEN. The worker starts and serves, the relay applies each held call by its
    poll, and the health report names the app database."""
    prog = storefront.program()
    async with _app_database_with_outbox(scenario, prog) as app_db_url:
        worker = scenario.workers.start(
            'tests.e2e.scenarios.programs.storefront:app_listen_on_session_url', name='polls_for_now',
            env={storefront.APP_DATABASE_URL_VARIABLE: app_db_url, storefront.SESSION_URL_VARIABLE: NOTHING_ANSWERS_URL},
        )
        async with _producer_with_app_database(prog, scenario.url, app_db_url) as app:
            worker_id = await live_worker_id(app, worker.pid)
            applied = await _apply_times(app, prog, app_db_url, 'c1')
            waited = applied.applied_by - applied.committed_at
            # guarantee: O21p
            assert waited < (SAFETY_PASS_EVERY + PASS_MARGIN).total_seconds(), f'applied {waited:.2f} s after its commit'
            await _check_carts_done(app, scenario.url, {'c1'})

            async def named() -> perennial.HealthCheck | None:
                health = await app.ops.health()
                if not isinstance(health, perennial.Found):
                    return None
                facts = [entry for entry in health.value.workers if entry.id == worker_id]
                if not any(
                    isinstance(entry, perennial.WorkerFacts)
                    and [database.name for database in entry.app_databases_without_listen] == [storefront.SALES_DATABASE]
                    for entry in facts
                ):
                    return None
                return next(c for c in health.value.checks if c.name is perennial.HealthCheckName.APP_DATABASE_RELAYS)

            check = await wait_until(named, bound=STEP_BOUND, what='the snapshot of the worker names the app database')
            # guarantee: O19p
            assert check.status is perennial.HealthCheckStatus.FAILING, check
            assert storefront.SALES_DATABASE in check.detail, check
            shown = await _relays_on_the_workers_page(app, worker.pid)
            # guarantee: O17
            assert list(shown) == [storefront.SALES_DATABASE], shown


async def _relays_on_the_workers_page(app: perennial.AsyncPerennial, pid: int) -> dict[str, datetime]:
    """The app databases without a LISTEN that the workers route of the web UI shows for the worker process `pid`, each
    with the time since when."""
    status, _, body = await asgi_get(app.ops.web_ui(access=perennial.WebAccess.open_to_every_caller(hosts=['localhost']), allow_commands=False), '/api/workers')
    assert status == 200, body[:500]
    listed = [json_object(item) for item in json_list(json_object(json.loads(body))['workers'])]
    [snapshot] = [found for found in (json_object(item['snapshot']) for item in listed) if found['pid'] == pid]
    databases = [json_object(entry) for entry in json_list(snapshot['app_databases_without_listen'])]
    return {str(each['name']): datetime.fromisoformat(str(each['since']).replace('Z', '+00:00')) for each in databases}


async def _relays_check(app: perennial.AsyncPerennial, status: perennial.HealthCheckStatus) -> perennial.HealthCheck:
    """The check of the relays, once the health report gives it with `status`."""

    async def read() -> perennial.HealthCheck | None:
        health = await app.ops.health()
        if not isinstance(health, perennial.Found):
            return None
        check = next(c for c in health.value.checks if c.name is perennial.HealthCheckName.APP_DATABASE_RELAYS)
        return check if check.status is status else None

    return await wait_until(read, bound=STEP_BOUND, what=f'the check of the relays is {status}')


async def _live_codes(app: perennial.AsyncPerennial) -> set[perennial.CheckProblemCode]:
    live = await app.ops.check_live()
    match live:
        case perennial.LiveCheckPassed():
            return set()
        case perennial.LiveCheckReport():
            return {problem.code for problem in (*live.problems, *live.findings)}
        case perennial.NotChecked():
            raise AssertionError(f'the live check did not run: {live}')


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_txn_02_a_relay_that_loses_its_listen_is_in_the_health_report_and_the_live_check_until_it_listens_again(
    scenario: Scenario,
) -> None:
    """The app database goes away while the worker runs: it ends every session and takes no new one. The worker serves on,
    and the health report and the live check name the database. When it is back, the relay listens again."""
    prog = storefront.program()
    async with _app_database_with_outbox(scenario, prog) as app_db_url:
        name = urlsplit(app_db_url).path.removeprefix('/')
        server_url = urlunsplit(urlsplit(app_db_url)._replace(path='/postgres'))
        worker = scenario.workers.start(
            'tests.e2e.scenarios.programs.storefront:app_listen', name='loses_its_listen',
            env={storefront.APP_DATABASE_URL_VARIABLE: app_db_url},
        )
        async with _producer_with_app_database(prog, scenario.url, app_db_url) as app:
            worker_id = await live_worker_id(app, worker.pid)
            _ = await _relays_check(app, perennial.HealthCheckStatus.PASSING)
            # guarantee: O19p
            assert perennial.CheckProblemCode.APP_DATABASE_RELAY_WITHOUT_LISTEN not in await _live_codes(app)
            before_the_loss = datetime.now(timezone.utc)
            with psycopg.connect(server_url, autocommit=True) as server:
                server.execute(sql.SQL('ALTER DATABASE {} ALLOW_CONNECTIONS false').format(sql.Identifier(name)))
                try:
                    server.execute('SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = %s', (name,))
                    lost = await _relays_check(app, perennial.HealthCheckStatus.FAILING)
                    # guarantee: O19p
                    assert storefront.SALES_DATABASE in lost.detail, lost
                    assert perennial.CheckProblemCode.APP_DATABASE_RELAY_WITHOUT_LISTEN in await _live_codes(app)
                    health = await app.ops.health()
                    assert isinstance(health, perennial.Found), health
                    facts = next(entry for entry in health.value.workers if entry.id == worker_id)
                    assert isinstance(facts, perennial.WorkerFacts), facts
                    (database,) = facts.app_databases_without_listen
                    assert database.name == storefront.SALES_DATABASE and database.since >= before_the_loss, database
                    # guarantee: O17
                    assert await _relays_on_the_workers_page(app, worker.pid) == {database.name: database.since}
                finally:
                    server.execute(sql.SQL('ALTER DATABASE {} ALLOW_CONNECTIONS true').format(sql.Identifier(name)))
            _ = await _relays_check(app, perennial.HealthCheckStatus.PASSING)
            # guarantee: O19p
            assert perennial.CheckProblemCode.APP_DATABASE_RELAY_WITHOUT_LISTEN not in await _live_codes(app)
            # guarantee: O17
            assert await _relays_on_the_workers_page(app, worker.pid) == {}
            _ = await _commit_cart(app, prog, app_db_url, 'c1')
            await _check_carts_done(app, scenario.url, {'c1'})
