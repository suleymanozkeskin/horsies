# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Product bugs that scenarios CTL-01, CTL-05, TXN-01 and HOK-01 found, each as the smallest reproduction.

Each test is a strict xfail: it fails today for the named reason and must pass when the bug is fixed (then the
`xfail` mark is removed and the scenario that carries the behaviour takes it over). One test is not strict: its bug
is intermittent (it shows in about three of five runs), so a pass is not proof of a fix.
"""

from __future__ import annotations

import asyncio

import pytest

import horsies
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, wait_for_workers
from tests.e2e.scenarios.programs import claims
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
    scenario.workers.start('tests.e2e.scenarios.programs.claims:app_isolated', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await wait_for_workers(app, 1)
        run = await drive_claim_three(app, prog, scenario.url, unmatched_evidence=True)
        await wait_end(app, run)
        events = await inv.history(app, run)
        assert inv.events_of(events, horsies.SignalNotConsumedAtEndEvent), 'the unconsumed Evidence is reported at the end'


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.xfail(
    strict=False,
    raises=AssertionError,
    reason=(
        'A task body on a shared async seat that never looks at its stop request, when stopped by a cancel, makes the '
        'worker close its shared async child ("a task needed a second cancel"); the child stays DRAINING past '
        'max_drain_time while that body still runs, and every wake-up of that child stalls: the due sleep of one run '
        'and the deadline of another never fire, and a third run stays ENDING. A second variant of the same path ends '
        'the worker with the panic "a second wake-up of workflow run ... was dispatched by this worker" '
        '(core/src/worker/from_manifest/child_exits.rs:168). Suspected: the drain of a shared child that holds a '
        'stopped task, and the re-dispatch of the wake-ups that the closed child held.'
    ),
)
async def test_ctl_05_bug_a_stopped_stubborn_shared_async_body_stalls_the_wake_ups_of_other_runs(
    scenario: Scenario,
) -> None:
    prog = claims.program(Mode.SHARED_ASYNC, cooperative=False)
    scenario.workers.start('tests.e2e.scenarios.programs.claims:stubborn_app_shared_async', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await wait_for_workers(app, 1)
        url = scenario.url
        await asyncio.gather(
            drive_claim_one(app, prog, url), drive_claim_two(app, prog, url), drive_claim_three(app, prog, url)
        )
