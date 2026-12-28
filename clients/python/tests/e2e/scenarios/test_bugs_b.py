# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Product bugs that scenarios CTL-01, CTL-05, TXN-01 and HOK-01 found, each as the smallest reproduction.

The bugs are fixed: each test pins the fixed behaviour as a regression test. The stall of the wake-ups of other runs
behind a child closed by a body that ignores its stop is fixed too: CTL-05 carries it (its case
`shared_async-bodies_ignore_their_stop`), and `test_closing_child.py` pins it on each shared seat kind.
"""

from __future__ import annotations


import pytest

import perennial
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, wait_for_workers
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.harness import wait_until, when_range_open
from tests.e2e.scenarios.programs import claims_desk as claims, notifications
from tests.e2e.scenarios.programs.notifications import OrderIn, Release
from tests.e2e.scenarios.test_composition import STEP_BOUND
from tests.e2e.scenarios.test_hooks import wait_wait_open
from tests.e2e.scenarios.programs.common import Mode
from tests.e2e.scenarios.test_control import drive_claim_three, wait_end


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_ctl_05_bug_history_of_a_run_that_ended_with_an_unconsumed_signal(scenario: Scenario) -> None:
    prog = claims.program(Mode.ISOLATED)
    scenario.workers.start('tests.e2e.scenarios.programs.claims_desk:app_isolated', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await wait_for_workers(app, 1)
        run = await drive_claim_three(app, prog, scenario.url, unmatched_evidence=True)
        await wait_end(app, run)
        events = await inv.history(app, run)
        # guarantee: R34p
        assert inv.events_of(events, perennial.SignalNotConsumedAtEndEvent), 'the unconsumed Evidence is reported at the end'


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_hok_01_bug_the_refused_end_hook_event_names_its_position_in_the_list(scenario: Scenario) -> None:
    prog = notifications.program(Mode.SHARED_ASYNC)
    scenario.workers.start('tests.e2e.scenarios.programs.notifications:app_shared_async', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await wait_for_workers(app, 1)
        first = await when_range_open(lambda: app.start(prog.order_flow, OrderIn(order_id='o1')))
        # guarantee: R18p
        assert isinstance(first, perennial.Started), first
        await wait_wait_open(app, first.run, 'o1: the Release wait open')
        released = await app.signal(first.run, Release(reason='paid'), match_key='o1')
        # guarantee: R19p
        assert isinstance(released, perennial.Signaled), released
        await app.wait(first.run, max_wait=STEP_BOUND)

        async def standing() -> bool | None:
            return True if ledger.body_starts(scenario.url, 'slow_hook') else None

        await wait_until(standing, bound=STEP_BOUND, what='o1: slow_hook holds the one place')
        second = await app.start(prog.order_flow, OrderIn(order_id='o2'))
        # guarantee: R24p
        assert isinstance(second, perennial.Started), second
        await wait_wait_open(app, second.run, 'o2: the Release wait open')
        cancelled = await app.cancel(second.run, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='cancel')
        # guarantee: R27p
        assert isinstance(cancelled, perennial.Applied), cancelled
        await app.wait(second.run, max_wait=STEP_BOUND)
        refused = inv.events_of(await inv.history(app, second.run), perennial.EndHookNotStartedEvent)
        # guarantee: R28p
        assert [(e.step, e.hook, e.code) for e in refused] == [(None, 2, 'RUN_LIMIT_FULL')], refused
        ledger.open_gate(scenario.url, notifications.HOOK_GATE)
