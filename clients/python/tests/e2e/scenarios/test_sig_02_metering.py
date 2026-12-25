# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario SIG-02: usage metering. `signal_or_start` keeps one run per customer on both forms, also under concurrent
callers, and refuses a key whose run ended inside its keep window."""

from __future__ import annotations

import asyncio
from datetime import timedelta
from typing import Any, Final

import pytest

import horsies
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, wait_for_workers, wait_until, when_range_open
from tests.e2e.scenarios.helpers_a import check_fresh_app_reads
from tests.e2e.scenarios.helpers_f import STEP_BOUND, wait_end
from tests.e2e.scenarios.programs.common import Mode
from tests.e2e.scenarios.programs.metering import KEEP, Billed, Close, MeterIn, Metered, Usage, program

MODE_PARAMS: Final = [pytest.param(Mode.SHARED_ASYNC, id='shared_async'), pytest.param(Mode.ISOLATED, id='isolated')]
CONCURRENT_CALLERS: Final = 8


def key_of(customer: str) -> horsies.Once:
    return horsies.Once(f'cust-{customer}', keep=KEEP)


async def consumed_count(app: horsies.AsyncHorsies, run: horsies.AnyWorkflowRunRef) -> int:
    return len(inv.events_of(await inv.history(app, run), horsies.SignalConsumedEvent))


async def wait_consumed(app: horsies.AsyncHorsies, run: horsies.AnyWorkflowRunRef, count: int, *, what: str) -> None:
    async def read() -> bool | None:
        return True if await consumed_count(app, run) >= count else None

    await wait_until(read, bound=STEP_BOUND, what=what)


async def check_signal_events(
    app: horsies.AsyncHorsies, run: horsies.AnyWorkflowRunRef, *, accepted: dict[str, int], consumed: dict[str, int], left: dict[str, int],
    subject: str
) -> None:
    """signals_once: each accepted signal has one accepted event, then one consumed or not-consumed-at-end event, per
    signal name, and no wait took two signals."""
    events = await inv.history(app, run)
    # guarantee: R05p
    assert len(inv.events_of(events, horsies.WorkflowRunStartedEvent)) == 1, f'{subject}: more than one run start'
    accepted_seen: dict[str, int] = {}
    consumed_seen: dict[str, int] = {}
    left_seen: dict[str, int] = {}
    taken: list[horsies.SignalConsumedEvent] = []
    for _, event in events:
        match event:
            case horsies.SignalAcceptedEvent():
                accepted_seen[event.signal] = accepted_seen.get(event.signal, 0) + 1
            case horsies.SignalConsumedEvent():
                # guarantee: R14p
                assert accepted_seen.get(event.signal, 0) > consumed_seen.get(event.signal, 0) + left_seen.get(event.signal, 0), (
                    f'{subject}: consumed before accepted: {event}'
                )
                consumed_seen[event.signal] = consumed_seen.get(event.signal, 0) + 1
                taken.append(event)
            case horsies.SignalNotConsumedAtEndEvent():
                # guarantee: R03p
                assert accepted_seen.get(event.signal, 0) > consumed_seen.get(event.signal, 0) + left_seen.get(event.signal, 0), (
                    f'{subject}: left at end before accepted: {event}'
                )
                left_seen[event.signal] = left_seen.get(event.signal, 0) + 1
            case _:
                continue
    # guarantee: S6
    assert accepted_seen == {name: count for name, count in accepted.items() if count}, f'{subject}: accepted {accepted_seen}'
    assert consumed_seen == {name: count for name, count in consumed.items() if count}, f'{subject}: consumed {consumed_seen}'
    assert left_seen == {name: count for name, count in left.items() if count}, f'{subject}: left {left_seen}'
    assert len({e.step for e in taken}) == len(taken), f'{subject}: one step consumed two signals'


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODE_PARAMS)
async def test_sig_02_signal_or_start_keeps_one_run_per_customer_on_both_forms(scenario: Scenario, mode: Mode) -> None:
    prog = program(mode)
    scenario.workers.start(f'tests.e2e.scenarios.programs.metering:app_{mode.value}', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await wait_for_workers(app, 1)
        url = scenario.url

        # 1. A customer: the first signal starts the run, the second signals it.
        first = await when_range_open(
            lambda: app.signal_or_start(
                prog.meter_session, MeterIn(customer='c1'), Usage(units=5), key=key_of('c1'), dedup_key='c1-usage-1'
            )
        )
        assert isinstance(first, horsies.StartedWithSignal), first
        c1 = first.run
        second = await app.signal_or_start(
            prog.meter_session, MeterIn(customer='c1'), Usage(units=7), key=key_of('c1'), dedup_key='c1-usage-2'
        )
        assert isinstance(second, horsies.SignaledOpenRun) and second.run.id == c1.id, second

        # 2. Eight concurrent callers, eight dedup keys: one run, eight accepted signals.
        calls = [
            app.signal_or_start(
                prog.meter_session, MeterIn(customer='c2'), Usage(units=1), key=key_of('c2'), dedup_key=f'caller-{n}'
            )
            for n in range(CONCURRENT_CALLERS)
        ]
        answers = await asyncio.gather(*calls)
        started = [a for a in answers if isinstance(a, horsies.StartedWithSignal)]
        signaled = [a for a in answers if isinstance(a, horsies.SignaledOpenRun)]
        assert len(started) == 1 and len(signaled) == CONCURRENT_CALLERS - 1, answers
        assert {a.run.id for a in (*started, *signaled)} == {started[0].run.id}, answers
        c2 = started[0].run

        # 3. The graph: the first signal starts it, the second is buffered and never consumed.
        g_first = await app.signal_or_start(
            prog.session_graph, MeterIn(customer='g1'), Usage(units=3), key=key_of('g1'), dedup_key='g1-usage-1'
        )
        assert isinstance(g_first, horsies.StartedWithSignal), g_first
        g1 = g_first.run
        g_second = await app.signal_or_start(
            prog.session_graph, MeterIn(customer='g1'), Usage(units=4), key=key_of('g1'), dedup_key='g1-usage-2'
        )
        assert isinstance(g_second, horsies.SignaledOpenRun) and g_second.run.id == g1.id, g_second

        # 4. Close the two sessions after they took every usage; wait for the ends.
        await wait_consumed(app, c1, 2, what='c1 took both usages')
        await wait_consumed(app, c2, CONCURRENT_CALLERS, what='c2 took all usages')
        for run in (c1, c2):
            closed = await app.signal(run, Close(reason='month end'))
            assert isinstance(closed, horsies.Signaled), closed
        end_c1 = await wait_end(app, c1)
        end_c2 = await wait_end(app, c2)
        end_g1 = await wait_end(app, g1)
        assert end_c1 == horsies.Completed(Metered(customer='c1', total=12)), end_c1
        assert end_c2 == horsies.Completed(Metered(customer='c2', total=CONCURRENT_CALLERS)), end_c2
        assert end_g1 == horsies.Completed(Billed(customer='units-3')), end_g1

        # 5. Inside the keep window the key of an ended run is refused; a plain signal to it is refused too.
        refused = await app.signal_or_start(
            prog.meter_session, MeterIn(customer='c1'), Usage(units=1), key=key_of('c1'), dedup_key='c1-usage-3'
        )
        assert isinstance(refused, horsies.NotSignaledOrStarted), refused
        assert isinstance(refused.reason, horsies.KeyRunEndedInsideWindow), refused
        late = await app.signal(c1, Usage(units=1))
        assert isinstance(late, horsies.NotSignaled) and isinstance(late.reason, horsies.RunAlreadyEnded), late

        # signals_once, outcome_everywhere, lineage.
        await check_signal_events(
            app, c1, accepted={'sig02_usage': 2, 'sig02_close': 1}, consumed={'sig02_usage': 2, 'sig02_close': 1},
            left={}, subject='c1',
        )
        await check_signal_events(
            app, c2, accepted={'sig02_usage': CONCURRENT_CALLERS, 'sig02_close': 1},
            consumed={'sig02_usage': CONCURRENT_CALLERS, 'sig02_close': 1}, left={}, subject='c2',
        )
        await check_signal_events(
            app, g1, accepted={'sig02_usage': 2}, consumed={'sig02_usage': 1}, left={'sig02_usage': 1}, subject='g1'
        )
        for run, end in ((c1, end_c1), (c2, end_c2), (g1, end_g1)):
            await inv.check_workflow_end(app, run, horsies.RunEndKind.COMPLETED, end)
            await inv.check_origin(app, run, horsies.SentByCaller())
        sessions = await app.ops.list_runs(
            horsies.RunFilter.workflow_runs(workflow=prog.meter_session), page_size=inv.PAGE_SIZE
        )
        assert isinstance(sessions, horsies.Found), sessions
        assert {item.run for item in sessions.value.items} == {c1.id, c2.id}, sessions.value.items
        graphs = await app.ops.list_runs(
            horsies.RunFilter.workflow_runs(workflow=prog.session_graph), page_size=inv.PAGE_SIZE
        )
        assert isinstance(graphs, horsies.Found), graphs
        assert {item.run for item in graphs.value.items} == {g1.id}, graphs.value.items
        await check_fresh_app_reads(prog.definitions, url, [(c1, end_c1), (c2, end_c2), (g1, end_g1)])

        # Task-run end surfaces of the bill steps and the graph record node.
        task_refs: list[tuple[Any, object]] = []
        for label, run in (('c1', c1), ('c2', c2)):
            steps = [s for s in await inv.steps(app, run) if isinstance(s, horsies.StepEnded) and s.kind is horsies.StepKind.TASK]
            assert len(steps) == 1, (label, steps)
            made = await inv.step_run_id(app, run, steps[0].number, prog.bill)
            assert made is not None
            task_refs.append((prog.bill.ref(made), horsies.Completed(Billed(customer=label))))
        record_id = await inv.step_run_id(app, g1, 'record', prog.record)
        assert record_id is not None
        task_refs.append((prog.record.ref(record_id), horsies.Completed(Billed(customer='units-3'))))
        for task_ref, task_end in task_refs:
            assert await app.wait(task_ref, max_wait=timedelta(0)) == task_end, (task_ref, task_end)
            task_state = await app.state(task_ref)
            assert isinstance(task_state, horsies.Found) and task_state.value.state == horsies.RunEnded(
                end=horsies.RunEndKind.COMPLETED
            ), task_state
            task_attempts = await inv.attempts(app, task_ref)
            assert len(task_attempts) == 1 and isinstance(task_attempts[0].end, horsies.AttemptCompleted), task_attempts
        await check_fresh_app_reads(prog.definitions, url, task_refs)

        # effects_once, bodies_bounded, no_stuck_run.
        inv.check_effects_once(url, {'bill': {'c1', 'c2'}, 'record': {'g1'}})
        inv.check_body_starts(url, {('bill', 'c1'): 1, ('bill', 'c2'): 1, ('record', 'g1'): 1})
        assert [e for e in ledger.repeats(url)] == []
        await inv.check_no_stuck_run(app)
