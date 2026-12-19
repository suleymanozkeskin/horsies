# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario SIG-03: expense approval. Signal-wait nodes with match keys and timeouts, a sleep node, buffered and
duplicate signals, a buffer that is full, and a signal that no node consumes."""

from __future__ import annotations

from datetime import timedelta
from typing import Any, Final

import pytest

import horsies
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, wait_for_workers
from tests.e2e.scenarios.helpers_a import check_fresh_app_reads
from tests.e2e.scenarios.helpers_f import start_workflow, wait_body_started, wait_end
from tests.e2e.scenarios.programs.approvals import COOL_OFF, Audited, Expense, FinanceApproval, ManagerApproval, Payment, program
from tests.e2e.scenarios.programs.common import Mode

MODE_PARAMS: Final = [pytest.param(Mode.ISOLATED, id='isolated'), pytest.param(Mode.SHARED_ASYNC, id='shared_async')]
E1: Final = 'E1'
E2: Final = 'E2'
EB: Final = 'EB'

BUG_SIG03_FEED_AND_HISTORY: Final = (
    'BUG: a feed read window whose only reference to a signal name is a SignalNotConsumedAtEnd event fails with '
    'HorsiesDefect conversion: FeedGroup: core/src/feed/decode.rs Needs::needs_of adds signal_names for '
    'SignalConsumed and refused version moves but not for WorkflowEventKind::UnconsumedSignalAtEnd, so the name id '
    'is not read. Smallest reproduction: start expense_approval, send a buffered ManagerApproval that no node '
    'consumes, end the run, then read the feed with a fresh reader whose second window holds only the end group. '
    'Also app.history of the second run cancelled with a buffered unconsumed FinanceApproval raises '
    'HorsiesDefect HistoryReadContract (core/src/feed/decode.rs decode of SignalNotConsumedAtEnd in history).'
)


async def node_facts(app: horsies.AsyncHorsies, run: Any, node: str) -> Any:
    facts = [s for s in await inv.steps(app, run) if getattr(s, 'node', None) == node]
    assert len(facts) == 1, f'{node}: {facts}'
    return facts[0]


@pytest.mark.xfail(strict=True, reason=BUG_SIG03_FEED_AND_HISTORY)
@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODE_PARAMS)
async def test_sig_03_signal_wait_nodes_take_buffered_signals_by_match_key_and_time_out(scenario: Scenario, mode: Mode) -> None:
    prog = program(mode)
    scenario.workers.start(f'tests.e2e.scenarios.programs.approvals:app_{mode.value}', name='w1')
    buffered, duplicate = horsies.SignalDelivery.BUFFERED, horsies.SignalDelivery.DUPLICATE
    async with open_app(prog.definitions, scenario.url) as app:
        await wait_for_workers(app, 1)
        url = scenario.url
        run = await start_workflow(app, prog.expense_approval, Expense(expense_id=E1))
        await wait_body_started(url, 'submit', {E1}, what='submit standing at its gate')

        # 1. Signals before the manager node is ready are buffered; the same dedup key is a duplicate; a signal of
        # another match key stays in the buffer.
        approval = ManagerApproval(approver='manager-a')
        sent = await app.signal(run, approval, match_key=E1, dedup_key='m1')
        assert isinstance(sent, horsies.Signaled) and sent.sent.delivery is buffered, sent
        again = await app.signal(run, approval, match_key=E1, dedup_key='m1')
        assert isinstance(again, horsies.Signaled) and again.sent.delivery is duplicate, again
        other = await app.signal(run, ManagerApproval(approver='manager-b'), match_key=E2)
        assert isinstance(other, horsies.Signaled) and other.sent.delivery is buffered, other

        # 2. A second run: the finance buffer of one holds one signal; the second is refused.
        second = await start_workflow(app, prog.expense_approval, Expense(expense_id=EB))
        await wait_body_started(url, 'submit', {EB}, what='the second submit standing at its gate')
        first_finance = await app.signal(second, FinanceApproval(approver='finance-a'))
        assert isinstance(first_finance, horsies.Signaled) and first_finance.sent.delivery is buffered, first_finance
        full = await app.signal(second, FinanceApproval(approver='finance-b'))
        assert isinstance(full, horsies.NotSignaled) and isinstance(full.reason, horsies.SignalBufferFull), full

        # 3. Open the first run; it ends. The second run is cancelled (its submit never ran).
        ledger.open_gate(url, f'submit:{E1}')
        end = await wait_end(app, run)
        assert end == horsies.Completed(Payment(expense_id=E1, approver='manager-a')), end
        await inv.check_workflow_end(app, run, horsies.RunEndKind.COMPLETED, end)
        cancelled = await app.cancel(second, running_steps=horsies.RunningSteps.STOP_RUNNING_STEPS, reason='buffer test done')
        assert isinstance(cancelled, horsies.Applied), cancelled
        await wait_end(app, second)
        ledger.open_gate(url, f'submit:{EB}')

        # Nodes: finance timed out with SIGNAL_WAIT_TIMED_OUT, book skipped, the sleep node waited its length from
        # the manager end, audit ran after both ends and read its outcome.
        finance_facts = await node_facts(app, run, 'finance')
        assert isinstance(finance_facts, horsies.StepEnded) and finance_facts.end is horsies.RunEndKind.FAILED, finance_facts
        finance_step = await app.step(run, 'finance', prog.expense_approval)
        assert isinstance(finance_step, horsies.Found), finance_step
        finance_outcome = finance_step.value.outcome
        assert isinstance(finance_outcome, horsies.NotCompleted), finance_outcome
        assert isinstance(finance_outcome.reason, horsies.SystemFailure), finance_outcome
        assert finance_outcome.reason.code is horsies.BuiltInCode.SIGNAL_WAIT_TIMED_OUT, finance_outcome
        book = await node_facts(app, run, 'book')
        assert isinstance(book, horsies.StepSkipped), book
        events = await inv.history(app, run)
        manager_number = (await node_facts(app, run, 'manager')).number
        manager_ended_at = max(
            at for at, e in events
            if isinstance(e, horsies.StepRecordedEvent) and e.step == manager_number
            and e.state is horsies.StepStateCode.SUCCEEDED
        )
        sleep_number = (await node_facts(app, run, 'cool_off')).number
        records = [
            (at, e.state) for at, e in events
            if isinstance(e, horsies.StepRecordedEvent) and e.step == sleep_number
        ]
        began = min(at for at, _ in records)
        ended = max(at for at, state in records if state is horsies.StepStateCode.SUCCEEDED)
        assert began >= manager_ended_at, (began, manager_ended_at)
        assert ended - manager_ended_at >= COOL_OFF - timedelta(0), f'the sleep node ended after {ended - manager_ended_at}'
        assert ended - began >= COOL_OFF - timedelta(0), f'the sleep node ended after {ended - began}'
        audit_step = await app.step(run, 'audit', prog.audit)
        assert isinstance(audit_step, horsies.Found) and audit_step.value.outcome == horsies.Completed(Audited(expense_id=E1)), audit_step

        # signals_once: the accepted signals of the first run, the consumed one, the one of the other key left over;
        # the second run's one buffered FinanceApproval is left unconsumed at its end.
        accepted = inv.events_of(events, horsies.SignalAcceptedEvent)
        assert [a.delivery for a in accepted] == [buffered, buffered], accepted
        assert len(inv.events_of(events, horsies.SignalConsumedEvent)) == 1
        assert len(inv.events_of(events, horsies.SignalNotConsumedAtEndEvent)) == 1
        await inv.check_signals_once(app, second, [buffered])
        assert len(inv.events_of(await inv.history(app, second), horsies.SignalNotConsumedAtEndEvent)) == 1

        # outcome_everywhere, effects_once, bodies_bounded, no_stuck_run.
        await check_fresh_app_reads(prog.definitions, url, [(run, end)])
        inv.check_effects_once(url, {'submit': {E1}, 'pay': {E1}, 'audit': {E1}})
        inv.check_body_starts(url, {('submit', E1): 1, ('submit', EB): 1, ('pay', E1): 1, ('audit', E1): 1})
        await inv.check_no_stuck_run(app)

