# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Product bugs that scenarios CTL-01, CTL-05, TXN-01 and HOK-01 found, each as the smallest reproduction.

Each test is a strict xfail: it fails today for the named reason and must pass when the bug is fixed (then the
`xfail` mark is removed and the scenario that carries the behaviour takes it over).
"""

from __future__ import annotations

import asyncio

import pytest

import horsies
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
from tests.e2e.scenarios.test_control import drive_claim_one, drive_claim_three, drive_claim_two, wait_end


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.xfail(
    strict=True,
    raises=horsies.HorsiesDefect,
    reason=(
        'app.history of a durable run that ended with an unconsumed buffered signal raises HorsiesDefect '
        '(conversion: HistoryReadContract). Suspected: the decode of the UnconsumedSignalAtEnd event '
        '(core/src/feed/decode.rs, signal_name_of) or the history read that builds it '
        '(core/src/operations/reads, read_contract_broken).'
    ),
)
async def test_ctl_05_bug_history_of_a_run_that_ended_with_an_unconsumed_signal(scenario: Scenario) -> None:
    prog = claims.program(Mode.ISOLATED)
    scenario.workers.start('tests.e2e.scenarios.programs.claims_desk:app_isolated', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await wait_for_workers(app, 1)
        run = await drive_claim_three(app, prog, scenario.url, unmatched_evidence=True)
        await wait_end(app, run)
        events = await inv.history(app, run)
        assert inv.events_of(events, horsies.SignalNotConsumedAtEndEvent), 'the unconsumed Evidence is reported at the end'


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.xfail(
    strict=True,
    raises=AssertionError,
    reason=(
        'A task body on a shared async seat that never looks at its stop request, when stopped by a cancel, makes the '
        'worker close its shared async child ("a task needed a second cancel"); the child stays DRAINING past '
        'max_drain_time while that body still runs, and every wake-up of that child stalls: the due sleep of one run '
        'and the deadline of another never fire, and a third run stays ENDING. The strict assertion waits for the three '
        'claims to end and finds StillOpen. A second variant of the same path ends the worker with the panic '
        '"a second wake-up of workflow run ... was dispatched by this worker" '
        '(core/src/worker/from_manifest/child_exits.rs:168). Suspected: the drain of a shared child that holds a '
        'stopped task, and the re-dispatch of the wake-ups that the closed child held.'
    ),
)
async def test_ctl_05_bug_a_stopped_stubborn_shared_async_body_stalls_the_wake_ups_of_other_runs(
    scenario: Scenario,
) -> None:
    prog = claims.program(Mode.SHARED_ASYNC, cooperative=False)
    scenario.workers.start('tests.e2e.scenarios.programs.claims_desk:stubborn_app_shared_async', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await wait_for_workers(app, 1)
        url = scenario.url
        c1, c2, c3 = await asyncio.gather(
            drive_claim_one(app, prog, url), drive_claim_two(app, prog, url), drive_claim_three(app, prog, url)
        )
        end_c1, end_c2, end_c3 = await asyncio.gather(
            wait_end(app, c1), wait_end(app, c2), wait_end(app, c3)
        )
        assert isinstance(end_c1, horsies.Completed), f'the resumed claim did not end: {end_c1}'
        assert isinstance(end_c2, horsies.NotCompleted), f'the expired claim did not end: {end_c2}'
        assert isinstance(end_c3, horsies.NotCompleted), f'the cancelled claim did not end: {end_c3}'


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.xfail(
    strict=True,
    raises=AssertionError,
    reason=(
        'EndHookNotStartedEvent.hook of a refused run end hook is 3 where the run has two run end hooks and the refused '
        'one is the second (the event says the 1-based position of the hook in its list; the core unit test expects 2 '
        'for the second). Suspected: the index that core/src/workflow_engine/hooks/start.rs writes for a durable '
        'run, or the list that the Python client sends for a definition with `end_hooks` (all three clients share the core).'
    ),
)
async def test_hok_01_bug_the_refused_end_hook_event_names_its_position_in_the_list(scenario: Scenario) -> None:
    prog = notifications.program(Mode.SHARED_ASYNC)
    scenario.workers.start('tests.e2e.scenarios.programs.notifications:app_shared_async', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await wait_for_workers(app, 1)
        first = await when_range_open(lambda: app.start(prog.order_flow, OrderIn(order_id='o1')))
        assert isinstance(first, horsies.Started), first
        await wait_wait_open(app, first.run, 'o1: the Release wait open')
        released = await app.signal(first.run, Release(reason='paid'), match_key='o1')
        assert isinstance(released, horsies.Signaled), released
        await app.wait(first.run, max_wait=STEP_BOUND)

        async def standing() -> bool | None:
            return True if ledger.body_starts(scenario.url, 'slow_hook') else None

        await wait_until(standing, bound=STEP_BOUND, what='o1: slow_hook holds the one place')
        second = await app.start(prog.order_flow, OrderIn(order_id='o2'))
        assert isinstance(second, horsies.Started), second
        await wait_wait_open(app, second.run, 'o2: the Release wait open')
        cancelled = await app.cancel(second.run, running_steps=horsies.RunningSteps.STOP_RUNNING_STEPS, reason='cancel')
        assert isinstance(cancelled, horsies.Applied), cancelled
        await app.wait(second.run, max_wait=STEP_BOUND)
        refused = inv.events_of(await inv.history(app, second.run), horsies.EndHookNotStartedEvent)
        assert [(e.step, e.hook, e.code) for e in refused] == [(None, 2, 'RUN_LIMIT_FULL')], refused
        ledger.open_gate(scenario.url, notifications.HOOK_GATE)
