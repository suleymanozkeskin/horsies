# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Caller-transaction scenarios of the catalog (TXN-...), on live workers."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final, cast

import psycopg
import pytest

import horsies
from tests.conftest import create_temp_database, drop_temp_database
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import (
    IDLE_IN_TRANSACTION_SESSION_TIMEOUT,
    live_worker_id,
    open_app,
    wait_for_workers,
    wait_until,
    when_range_open,
)
from tests.e2e.scenarios.helpers_a import check_fresh_app_reads
from tests.e2e.scenarios.programs import intake, storefront
from tests.e2e.scenarios.programs.intake import OrderRef, Paid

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
    app: horsies.AsyncHorsies, prog: intake.Program, url: str, order_id: str, *, commit: bool
) -> Placed:
    """One application transaction: the order row, a send, a held start, a held signal to that start, a held start of
    a graph, a keyed send; then the commit or the rollback of the application."""
    async with await psycopg.AsyncConnection.connect(url) as connection:
        async with app.transaction(connection) as tx:
            await connection.execute('INSERT INTO e2e_orders (order_id) VALUES (%s)', (order_id,))
            ref = OrderRef(order_id=order_id)
            sent = await tx.send(prog.confirm_email, ref)
            started = await tx.start(prog.fulfil, ref)
            assert isinstance(started, horsies.StartHeld), started
            signalled = await tx.signal(started.run, Paid(amount_cents=1_000), match_key=order_id)
            invoiced = await tx.start(prog.invoice, ref)
            keyed = await tx.send_keyed(
                prog.send_receipt, ref, key=horsies.Once(f'receipt-{order_id}', keep=timedelta(hours=1))
            )
        if commit:
            await connection.commit()
        else:
            await connection.rollback()
    assert isinstance(sent, horsies.SentOnCommit), sent
    assert isinstance(started, horsies.StartHeld), started
    assert isinstance(signalled, horsies.SignalHeld), signalled
    assert isinstance(invoiced, horsies.StartHeld), invoiced
    assert isinstance(keyed, horsies.SendHeld), keyed
    return Placed(order_id=order_id, sent=sent, started=started, signalled=signalled, invoiced=invoiced, keyed=keyed)


async def answer_of[A](app: horsies.AsyncHorsies, call: horsies.AnyDeferredCall, *, wanted: type[A], what: str) -> A:
    """The answer of a held call once it is of type `wanted` (before that: not committed yet, not applied yet)."""

    async def read() -> A | None:
        answer = await app.call_answer(call)  # pyright: ignore[reportCallIssue]  # SAFETY: the call is one of the deferred call forms that call_answer takes; each overload returns the held answer of that call form
        if not isinstance(answer, wanted):  # pyright: ignore[reportUnnecessaryIsInstance]  # SAFETY: call_answer returns the held answer or a not-applied outcome; `wanted` names which held answer the caller waits for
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
        # An id range is open once a worker booted; a held start must not meet ID_RANGE_NOT_OPEN.
        probe = await when_range_open(lambda: app.start(prog.invoice, OrderRef(order_id='probe')))
        # guarantee: R07p
        assert isinstance(probe, horsies.Started), probe
        url = scenario.url
        committed = await place_order(app, prog, url, 'o1', commit=True)
        rolled_back = await place_order(app, prog, url, 'o2', commit=False)

        # The commit: the send is visible at commit; every held call is applied after it, in order.
        # guarantee: O15p
        assert isinstance(committed.sent, horsies.SentOnCommit), committed.sent
        # guarantee: O16p
        assert isinstance(committed.started, horsies.StartHeld), committed.started
        # guarantee: O22p
        assert isinstance(committed.signalled, horsies.SignalHeld), committed.signalled
        # guarantee: P8-3
        assert isinstance(committed.invoiced, horsies.StartHeld), committed.invoiced
        # guarantee: S21
        assert isinstance(committed.keyed, horsies.SendHeld), committed.keyed
        started = await answer_of(app, committed.started.call, wanted=horsies.Started, what='o1: the held start applied')
        assert started.run == committed.started.run and not started.already_started, started
        signalled = await answer_of(app, committed.signalled.call, wanted=horsies.Signaled, what='o1: the held signal applied')
        assert isinstance(signalled, horsies.Signaled), signalled
        invoiced = await answer_of(app, committed.invoiced.call, wanted=horsies.Started, what='o1: the held graph start applied')
        assert invoiced.run == committed.invoiced.run and not invoiced.already_started, invoiced
        keyed = await answer_of(app, committed.keyed.call, wanted=horsies.Sent, what='o1: the keyed send applied')
        assert keyed.run == committed.keyed.run and not keyed.already_sent, keyed

        # Outcomes of the four runs, and the probe run that opened the id range.
        probe_end = await app.wait(probe.run, max_wait=STEP_BOUND)
        assert probe_end == horsies.Completed(intake.Done(effect='invoice', order_id='probe')), probe_end
        await inv.check_workflow_end(app, probe.run, horsies.RunEndKind.COMPLETED, probe_end)
        fulfil = committed.started.run
        end = await app.wait(fulfil, max_wait=STEP_BOUND)
        assert end == horsies.Completed(intake.Done(effect='fulfil', order_id='o1')), end
        await inv.check_workflow_end(app, fulfil, horsies.RunEndKind.COMPLETED, end)
        invoice_end = await app.wait(invoiced.run, max_wait=STEP_BOUND)
        assert invoice_end == horsies.Completed(intake.Done(effect='invoice', order_id='o1')), invoice_end
        await inv.check_workflow_end(app, invoiced.run, horsies.RunEndKind.COMPLETED, invoice_end)
        confirm_end = await app.wait(committed.sent.run, max_wait=STEP_BOUND)
        assert confirm_end == horsies.Completed(intake.Done(effect='confirm', order_id='o1')), confirm_end
        receipt_end = await app.wait(keyed.run, max_wait=STEP_BOUND)
        assert receipt_end == horsies.Completed(intake.Done(effect='receipt', order_id='o1')), receipt_end
        for task_run, subject in ((committed.sent.run, 'confirm_email'), (keyed.run, 'send_receipt')):
            state = await app.state(task_run)
            assert isinstance(state, horsies.Found), f'{subject}: {state}'
            assert state.value.state == horsies.RunEnded(end=horsies.RunEndKind.COMPLETED), f'{subject}: {state}'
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
        started_at = [i for i, (_, e) in enumerate(events) if isinstance(e, horsies.WorkflowRunStartedEvent)]
        accepted_at = [i for i, (_, e) in enumerate(events) if isinstance(e, horsies.SignalAcceptedEvent)]
        assert len(started_at) == 1 and len(accepted_at) == 1 and started_at[0] < accepted_at[0], (started_at, accepted_at)
        assert len(inv.events_of(events, horsies.SignalConsumedEvent)) == 1
        assert inv.events_of(events, horsies.SignalNotConsumedAtEndEvent) == []
        await inv.check_signals_once(app, fulfil, [(horsies.SignalDelivery.BUFFERED, inv.SignalResolution.CONSUMED)])

        # The rollback: the held call text carries the aborted caller transaction, so each held call reads
        # CallNotCommitted at once, while the id window of today is still open. The calls of the committed twin were
        # applied above; no run, no effect, no row of the rollback exists.
        assert isinstance(rolled_back.sent, horsies.SentOnCommit), rolled_back.sent
        assert isinstance(rolled_back.started, horsies.StartHeld), rolled_back.started
        assert isinstance(rolled_back.signalled, horsies.SignalHeld), rolled_back.signalled
        assert isinstance(rolled_back.invoiced, horsies.StartHeld), rolled_back.invoiced
        assert isinstance(rolled_back.keyed, horsies.SendHeld), rolled_back.keyed
        for call in (rolled_back.started.call, rolled_back.signalled.call, rolled_back.invoiced.call, rolled_back.keyed.call):
            answer = await app.call_answer(call)
            assert isinstance(answer, horsies.CallNotCommitted), f'o2: a held call of the rolled back transaction: {answer}'
        for run in (rolled_back.sent.run, rolled_back.started.run, rolled_back.invoiced.run, rolled_back.keyed.run):
            state = await app.state(run)
            assert not isinstance(state, horsies.Found), f'o2: a run exists after the rollback: {state}'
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


HOLD_OUTBOX_DELETE: Final = """
CREATE OR REPLACE FUNCTION e2e_hold_outbox_delete() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_sleep(30);
    RETURN OLD;
END $$;
CREATE TRIGGER e2e_hold_outbox_delete BEFORE DELETE ON public.horsies_app_outbox
FOR EACH ROW EXECUTE FUNCTION e2e_hold_outbox_delete();
"""
"""Holds the delete of every outbox row after the relay committed its apply on the horsies database."""


@dataclass(frozen=True)
class CartCalls:
    """The held calls of one cart transaction on the app database outbox."""

    cart_id: str
    started: Any
    sent: Any
    session: Any


def _producer_with_app_database(prog: storefront.Program, horsies_url: str, app_url: str) -> horsies.AsyncHorsies:
    created = horsies.AsyncHorsies.create(
        prog.definitions,
        database=horsies.Database(url=horsies_url),
        app_databases=(
            horsies.AppDatabase(
                storefront.SALES_DATABASE, url=app_url, relay_wake=horsies.RelayWake.poll(storefront.POLL_EVERY)
            ),
        ),
    )
    assert isinstance(created, horsies.Ok), created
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
        setup.execute('DROP TRIGGER IF EXISTS e2e_hold_outbox_delete ON public.horsies_app_outbox')
        setup.execute('DROP FUNCTION IF EXISTS e2e_hold_outbox_delete()')


def _outbox_count(app_url: str) -> int:
    with psycopg.connect(app_url, autocommit=True) as conn:
        row = conn.execute('SELECT count(*) FROM public.horsies_app_outbox').fetchone()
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
    app: horsies.AsyncHorsies, prog: storefront.Program, app_url: str, cart_id: str
) -> CartCalls:
    """One application transaction on the app database: the cart row, a held start of checkout, a held email send
    and a held signal_or_start of cart_session; then the commit of the application."""
    async with await psycopg.AsyncConnection.connect(app_url) as connection:
        async with connection.transaction():
            tx = app.transaction(connection, database=storefront.SALES_DATABASE)
            await connection.execute('INSERT INTO e2e_carts (cart_id) VALUES (%s)', (cart_id,))
            ref = storefront.CartRef(cart_id=cart_id)
            started = await tx.start(prog.checkout, ref)
            sent = await tx.send(prog.email, ref)
            session = await tx.signal_or_start(
                prog.cart_session,
                ref,
                storefront.GoSignal(note=f'note-{cart_id}'),
                key=horsies.Once(f'cart-session-{cart_id}', keep=timedelta(hours=1)),
                match_key=cart_id,
            )
    assert isinstance(started, horsies.StartHeld), started
    assert isinstance(sent, horsies.SendHeld), sent
    assert isinstance(session, horsies.SignalOrStartHeld), session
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
            # A short worker with no app database installs the horsies schema (and opens today's id range), so the
            # application can install the outbox table before its worker starts.
            setup = scenario.workers.start(
                'tests.e2e.scenarios.programs.storefront:app_poll', name='setup', env={storefront.APP_DATABASE_URL_VARIABLE: ''}
            )
            await live_worker_id(app, setup.pid)
            setup.terminate()
            installed = await app.ops.install_outbox(storefront.SALES_DATABASE)
            # guarantee: O17p
            assert isinstance(installed, horsies.OutboxInstalled), installed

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
                return True if isinstance(state, horsies.Found) else None

            await wait_until(c00_found, bound=STEP_BOUND, what='c00: the poll relay created its checkout run')
            first_end = await app.wait(first[0].started.run, max_wait=STEP_BOUND)
            # guarantee: O18p
            assert first_end == horsies.Completed(storefront.Done(effect='checkout', cart_id='c00')), first_end
            # guarantee: O19p
            assert _outbox_count(app_db_url) == 30, 'the applied rows were not deleted: the trigger holds the delete'
            for held in first[1:]:
                pending = await app.call_answer(held.started.call)
                # guarantee: O21p
                assert isinstance(pending, horsies.CallNotYetApplied), pending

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
                    app, held.started.call, wanted=horsies.Started, what=f'{held.cart_id}: the fresh relay applied it'
                )
                assert not answer.already_started and answer.run.id == held.started.run.id, answer

            second = [await _commit_cart(app, prog, app_db_url, f'c{n:02d}') for n in range(10, 20)]
            await wait_until(lambda: _outbox_empty(app_db_url), bound=STEP_BOUND, what='the second batch outbox empty')

            carts = first + second
            for cart in carts:
                started = await answer_of(
                    app, cart.started.call, wanted=horsies.Started, what=f'{cart.cart_id}: checkout start applied'
                )
                assert not started.already_started and started.run.id == cart.started.run.id, started
                sent = await answer_of(
                    app, cart.sent.call, wanted=horsies.Sent, what=f'{cart.cart_id}: email send applied'
                )
                assert not sent.already_sent and sent.run.id == cart.sent.run.id, sent
                session = await answer_of(
                    app, cart.session.call, wanted=horsies.StartedWithSignal,
                    what=f'{cart.cart_id}: cart session signal_or_start applied',
                )
                assert session.run.id == cart.session.run.id, session

                checkout_end = await app.wait(started.run, max_wait=STEP_BOUND)
                assert checkout_end == horsies.Completed(storefront.Done(effect='checkout', cart_id=cart.cart_id)), checkout_end
                await inv.check_workflow_end(app, started.run, horsies.RunEndKind.COMPLETED, checkout_end)
                session_end = await app.wait(session.run, max_wait=STEP_BOUND)
                assert session_end == horsies.Completed(f'note-{cart.cart_id}'), session_end
                await inv.check_workflow_end(app, session.run, horsies.RunEndKind.COMPLETED, session_end)
                await inv.check_signals_once(
                    app, session.run, [(session.sent.delivery, inv.SignalResolution.CONSUMED)]
                )
                email_end = await app.wait(sent.run, max_wait=STEP_BOUND)
                assert email_end == horsies.Completed(storefront.Done(effect='email', cart_id=cart.cart_id)), email_end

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
            cleanup.execute('DROP TRIGGER IF EXISTS e2e_hold_outbox_delete ON public.horsies_app_outbox')
            cleanup.execute('DROP FUNCTION IF EXISTS e2e_hold_outbox_delete()')
        drop_temp_database(app_admin_url, app_db_name)
