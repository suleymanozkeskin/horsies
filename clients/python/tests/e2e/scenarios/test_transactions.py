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
from tests.e2e.scenarios.helpers_a import check_fresh_app_reads
from tests.e2e.scenarios.programs import intake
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


async def answer_of(app: horsies.AsyncHorsies, call: Any, *, wanted: type, what: str) -> Any:
    """The answer of a held call once it is of type `wanted` (before that: not committed yet, not applied yet)."""

    async def read() -> Any | None:
        answer = await app.call_answer(call)
        return answer if isinstance(answer, wanted) else None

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
        assert isinstance(probe, horsies.Started), probe
        url = scenario.url
        committed = await place_order(app, prog, url, 'o1', commit=True)
        rolled_back = await place_order(app, prog, url, 'o2', commit=False)

        # The commit: the send is visible at commit; every held call is applied after it, in order.
        assert isinstance(committed.sent, horsies.SentOnCommit), committed.sent
        assert isinstance(committed.started, horsies.StartHeld), committed.started
        assert isinstance(committed.signalled, horsies.SignalHeld), committed.signalled
        assert isinstance(committed.invoiced, horsies.StartHeld), committed.invoiced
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
        await inv.check_signals_once(app, fulfil, [horsies.SignalDelivery.BUFFERED])

        # The rollback: no record of the transaction exists, and the id window of today is open, so each held call
        # reads CallNotCommittedYet ("no record yet and the id window is open"); CallNotCommitted needs the window to
        # close. The calls of the committed twin were applied above; no run, no effect, no row of the rollback exists.
        assert isinstance(rolled_back.sent, horsies.SentOnCommit), rolled_back.sent
        assert isinstance(rolled_back.started, horsies.StartHeld), rolled_back.started
        assert isinstance(rolled_back.signalled, horsies.SignalHeld), rolled_back.signalled
        assert isinstance(rolled_back.invoiced, horsies.StartHeld), rolled_back.invoiced
        assert isinstance(rolled_back.keyed, horsies.SendHeld), rolled_back.keyed
        for call in (rolled_back.started.call, rolled_back.signalled.call, rolled_back.invoiced.call, rolled_back.keyed.call):
            answer = await app.call_answer(call)
            assert isinstance(answer, horsies.CallNotCommittedYet), f'o2: a held call of the rolled back transaction: {answer}'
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
