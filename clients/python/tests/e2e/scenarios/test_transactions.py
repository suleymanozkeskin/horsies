# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Caller-transaction scenarios of the catalog (TXN-...), on live workers."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final

import psycopg
import pytest

import horsies
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, wait_for_workers, wait_until, when_range_open
from tests.e2e.scenarios.programs import intake
from tests.e2e.scenarios.programs.intake import OrderRef, Paid

STEP_BOUND: Final = timedelta(seconds=60)
"""How long a held call, a run or an answer may take to show its state on a loaded machine."""

CALLER_TRANSACTION_DEFECT: Final = (
    'Every Python call that a caller transaction holds raises HorsiesDefect on this base: tx.start gives "start: core '
    'fact missing: the answer of a held call carries no pre-assigned run id" (horsies/core/wire_sends.py, _held). '
    'Fixed on p4/caller-transactions-held; TXN-01 passes when that branch lands.'
)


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
    return Placed(order_id=order_id, sent=sent, started=started, signalled=signalled, invoiced=invoiced, keyed=keyed)


async def answer_of(app: horsies.AsyncHorsies, call: Any, *, wanted: type, what: str) -> Any:
    """The answer of a held call once it is of type `wanted` (before that: not committed yet, not applied yet)."""

    async def read() -> Any | None:
        answer = await app.call_answer(call)
        return answer if isinstance(answer, wanted) else None

    return await wait_until(read, bound=STEP_BOUND, what=what)


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.xfail(strict=True, raises=horsies.HorsiesDefect, reason=CALLER_TRANSACTION_DEFECT)
async def test_txn_01_order_intake_in_the_applications_own_transaction(scenario: Scenario) -> None:
    prog = intake.program()
    scenario.workers.start('tests.e2e.scenarios.programs.intake:app_shared_async', name='w1')
    with psycopg.connect(scenario.url, autocommit=True) as setup:
        setup.execute('CREATE TABLE e2e_orders (order_id text PRIMARY KEY)')
    async with open_app(prog.definitions, scenario.url) as app:
        await wait_for_workers(app, 1)
        # An id range is open once a worker booted; a held start must not meet ID_RANGE_NOT_OPEN.
        probe = await when_range_open(lambda: app.start(prog.invoice, OrderRef(order_id='probe')))
        assert isinstance(probe, horsies.Started), probe
        url = scenario.url
        committed = await place_order(app, prog, url, 'o1', commit=True)
        rolled_back = await place_order(app, prog, url, 'o2', commit=False)

        # The commit: the send is visible at commit; every held call is applied after it, in order.
        assert isinstance(committed.sent, horsies.SentOnCommit), committed.sent
        started = await answer_of(app, committed.started.call, wanted=horsies.Started, what='o1: the held start applied')
        assert started.run == committed.started.run and not started.already_started, started
        signalled = await answer_of(app, committed.signalled.call, wanted=horsies.Signaled, what='o1: the held signal applied')
        assert isinstance(signalled, horsies.Signaled), signalled
        invoiced = await answer_of(app, committed.invoiced.call, wanted=horsies.Started, what='o1: the held graph start applied')
        keyed = await answer_of(app, committed.keyed.call, wanted=horsies.Sent, what='o1: the keyed send applied')
        assert not keyed.already_sent, keyed

        # Outcomes of the four runs.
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

        # The signal was applied after the start, and taken once.
        events = await inv.history(app, fulfil)
        started_at = [i for i, (_, e) in enumerate(events) if isinstance(e, horsies.WorkflowRunStartedEvent)]
        accepted_at = [i for i, (_, e) in enumerate(events) if isinstance(e, horsies.SignalAcceptedEvent)]
        assert len(started_at) == 1 and len(accepted_at) == 1 and started_at[0] < accepted_at[0], (started_at, accepted_at)
        assert len(inv.events_of(events, horsies.SignalConsumedEvent)) == 1
        assert inv.events_of(events, horsies.SignalNotConsumedAtEndEvent) == []

        # The rollback: every held call answers CallNotCommitted; no run, no effect, no row.
        for call in (rolled_back.started.call, rolled_back.signalled.call, rolled_back.invoiced.call, rolled_back.keyed.call):
            await answer_of(app, call, wanted=horsies.CallNotCommitted, what='o2: the held call reads rolled back')
        for run in (rolled_back.sent.run, rolled_back.started.run, rolled_back.invoiced.run, rolled_back.keyed.run):
            state = await app.state(run)
            assert not isinstance(state, horsies.Found), f'o2: a run exists after the rollback: {state}'
        with psycopg.connect(url, autocommit=True) as check:
            rows = check.execute('SELECT order_id FROM e2e_orders ORDER BY order_id').fetchall()
        assert rows == [('o1',)], f'order rows: {rows}'

        inv.check_effects_once(
            url, {'confirm': {'o1'}, 'fulfil': {'o1'}, 'invoice': {'o1', 'probe'}, 'receipt': {'o1'}}
        )
        inv.check_body_starts(
            url, {('confirm', 'o1'): 1, ('fulfil', 'o1'): 1, ('invoice', 'o1'): 1, ('invoice', 'probe'): 1, ('receipt', 'o1'): 1}
        )
        await inv.check_no_stuck_run(app)
